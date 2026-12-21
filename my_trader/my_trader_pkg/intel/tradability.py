"""intel 可投性硬闸统一模块 (股票池建设方案 SPEC 20260824 §7.2 权威单实现).

从 auction_rank.py 迁移 ``is_banned_name`` / ``is_new_listing`` (名称/上市日
两闸, 语义不变) 并新增分层挂载的 ``check_entry``: 黑名单 → 合规限制名单 →
可投域快照 (ST/上市时长/停牌/流动性/缓冲) 五道闸, 产出 ``TradabilityVerdict``
(受控枚举原因码). 各层 (初级池/中级池/高级池/部署预检/D1) 一律经本模块判定,
禁止任何层内嵌第二份实现 (authority_sources.md 禁「同语义、双实现」).

降级语义 (SPEC §7.1): 当日可投域快照缺失或详情覆盖率 <80% (系统级故障) 时,
跳过快照派生闸 (suspended/illiquid/not_in_universe/listing_days) 并记
``skipped=("universe",)`` —— 当日候选层退化为「无个股级流动性/时长闸」,
晨报标注降级; 黑名单/限制名单闸仍生效 (不随快照降级).
名称 ST/退市与新股首日闸走 xtquant 元信息 (SPEC §7.2), 不寄生快照;
快照行若带 name 亦作复核。元信息不可用时记 ``skipped=("name",)``.

降级可观测纪律 (审计 POOL-P2-01/02, 2026-09-08): 任一道闸降级 = 该闸在本进程内
已暗, 一律经 ``_warn_gate_degraded`` 留 WARNING (带 code / biz_date / 路径等可归因
上下文), 同闸进程内仅告警一次、其后逐次降 DEBUG 留痕 —— 与
``market/trading_session.py`` 的 ``_STRICT_DEGRADE_WARNED`` 同款纪律 (审计 P3-5,
2026-08-29: 降级必须有可观测告警 + 仅告警一次防刷屏)。**放行方向不变**
(2026-08-21 用户裁决「不因数据缺失误杀」), 本纪律只补可观测性, 不改闸门方向;
``skipped`` 仍是调用方的诚实通道 (消费侧接线见移交台账, 逐批落地)。
2026-09-12 F-13 补: ``instrument_id`` 解析失败同受本纪律 —— 无 id 时名称闸与
合规限制名单闸**整体跳过** (短路分支), 原实现零告警 (不在任何 except 分支上)。
"""

from __future__ import annotations

import contextlib
import json
import logging
import weakref
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.tradability")

# 真钱闸降级告警去重 (审计 POOL-P2-01/02, 2026-09-08)。
#
# 为什么需要: ``is_banned_name`` / ``is_new_listing`` 返回裸 bool、无 ``skipped``
# 通道, 取数失败只 ``logger.info`` 且不带 code —— 生产调用方 (momentum_confirm/
# pool_chain.py、momentum_entry.py、ebb/rank_scan.py、ebb/minute_loop.py) 逐票调用,
# xtdata 不可用时整批 ST/退/新股闸静默放行: 批日志里既无聚合信号也不升 WARNING,
# 值守按 WARNING 巡检看不到「全批闸暗」。``check_entry`` 的可投域快照降级分支
# 更是零日志 (只 append skipped, 而生产 6 个调用点全部只读 banned/reasons)。
# 同域先例: momentum_confirm/pool_chain.py::_load_theme_pool 2026-08-22 同款缺陷
# (只 debug → basicConfig(level=INFO) 下连日志都不落 → 「池链成功但全天零标的」)。
#
# 纪律 = 每闸每作用域仅 WARNING 一次 (防 ~5000 码逐票刷屏), 其后逐次 DEBUG 留痕;
# 与 market/trading_session.py::_STRICT_DEGRADE_WARNED 同源 (审计 P3-5)。
#
# 形态 = dict[闸名, 已告警作用域] 而非 set: 键空间恒 ≤ 闸数 (6), 常驻进程
# (momentum_confirm 五户池跨日不死) 逐日累积也不会无界增长 (D6 无界增长)。
# 作用域: 可投域快照闸传 biz_date (跨日必须再告警一次, 否则次日快照再缺就永久
# 静默); 其余闸无自然日参数, 传 "" = 与 trading_session 同款按进程去重。
_GATE_DEGRADE_WARNED: dict[str, str] = {}


def _warn_gate_degraded(
    gate: str,
    detail: str,
    exc: BaseException | None = None,
    *,
    scope: str = "",
) -> None:
    """真钱闸降级的可观测告警: 同 ``(gate, scope)`` 仅 WARNING 一次, 其后 DEBUG 留痕。

    - ``gate``: 去重键 = 闸名; ``scope``: 该闸的去重作用域 (见上方常量注释)。
    - ``detail``: 可归因上下文 (code / biz_date / coverage / 路径), 补 D7「异常后
      日志不可归因」缺口 —— 原 INFO 文案不带 code, 无法定位是哪只票哪次取数失败。
    - ``exc``: 有活跃异常时传实例, ``exc_info`` 打栈; 无异常的降级 (快照缺失)
      传 None, 避免打出 "NoneType: None" 噪声栈。
    - 本函数**只加可观测性, 不改任何闸门的放行/拦截方向** (R4 红线)。
    """
    seen = _GATE_DEGRADE_WARNED.get(gate)
    if seen is not None and seen == scope:
        logger.debug("可投性闸降级 (同闸同作用域重复, 已抑制 WARNING): %s: %s", gate, detail)
        return
    _GATE_DEGRADE_WARNED[gate] = scope or ""
    logger.warning(
        "可投性闸降级 (同闸同作用域仅告警一次, 其后降 DEBUG): %s: %s",
        gate,
        detail,
        exc_info=exc,
    )


# universe_summary 每 store 每 biz_date 缓存 (summary 是全表扫描,
# 批内逐条目判定须避免 O(n²); store 对象短命, 弱引用不泄漏).
_summary_cache: weakref.WeakKeyDictionary[Any, tuple[str, dict[str, Any]]] = (
    weakref.WeakKeyDictionary()
)


def _universe_summary_cached(
    store: Any, biz_date: date, detail_coverage_floor: float | None = None
) -> dict[str, Any]:
    """store.universe_summary 记忆化 (缓存键含降级线: cfg 覆盖不同线时不得串用).

    ``detail_coverage_floor`` 为 None 时按 store 默认口径调用 (测试替身只实现
    ``universe_summary(biz_date)`` 单参形态, 不追加关键字参数)。
    """
    key = f"{biz_date.isoformat()}|{detail_coverage_floor!r}"
    hit = _summary_cache.get(store)
    if hit is not None and hit[0] == key:
        return hit[1]
    summary = (
        store.universe_summary(biz_date)
        if detail_coverage_floor is None
        else store.universe_summary(biz_date, detail_coverage_floor=detail_coverage_floor)
    )
    with contextlib.suppress(TypeError):  # 极少数不可弱引用宿主: 仅本次不缓存
        _summary_cache[store] = (key, summary)
    return summary


# 受控枚举原因码 (SPEC §7.2 判定矩阵; 新增值走 schema 评审)
REASON_ST = "st"
REASON_NEW_LISTING = "new_listing"
REASON_SUSPENDED = "suspended"
REASON_ILLIQUID = "illiquid"
REASON_RESTRICTED = "restricted"
REASON_BLACKLIST = "blacklist"
REASON_NOT_IN_UNIVERSE = "not_in_universe"
REASON_NOT_INVESTABLE = "not_investable"
REASON_DETAIL_MISSING = "detail_missing"
REASONS_BANNED = frozenset(
    {
        REASON_ST,
        REASON_NEW_LISTING,
        REASON_SUSPENDED,
        REASON_ILLIQUID,
        REASON_RESTRICTED,
        REASON_BLACKLIST,
        REASON_NOT_IN_UNIVERSE,
        REASON_NOT_INVESTABLE,
    }
)


@dataclass(frozen=True)
class TradabilityVerdict:
    """可投性判定结果.

    - banned: 结构性禁入候选 (准入层拦截);
    - reasons: 禁入原因码 (受控枚举, 落 excluded_reasons/准入日志);
    - skipped: 无法判定的闸 (系统级降级, 如 universe 快照缺失/限制名单不可用).
    """

    banned: bool = False
    reasons: tuple[str, ...] = ()
    skipped: tuple[str, ...] = ()


def is_banned_name(code: str, xtdata: Any = None) -> bool:
    """ST 类 + 退市风险名称检测: instrument 名称 (xtquant 本地数据, 零网络).

    08-20 dry-run 实证: 极简快审 A2 仅凭规则层情报证据无法识别 ST
    (*ST威领 被 admitted), 故硬排除前置到规则层。检测失败按非禁用
    处理 (不因数据缺失误杀, A2 快审仍有兜底语义)。
    禁用规则 (2026-08-21 用户裁决: 池不含任何 ST 类与含「退」字标的):
    - ST 类: 复用 ``is_st_by_name`` 前缀族 ST / *ST / S*ST / SST (BUG-XTD-309);
    - 退市风险: 名称含「退」字 (退市整理股如「退市XX」/「XX退」).
    """
    try:
        if xtdata is None:
            from xtquant import xtdata as _xt

            xtdata = _xt
        det = xtdata.get_instrument_detail(code) or {}
    except Exception as e:
        _warn_gate_degraded(
            "名称闸(ST/退市风险)",
            f"元信息取数失败 code={code} → 按非禁用放行 (该闸已暗, 池可能混入 ST/退): {e!r}",
            e,
        )
        return False
    return _name_is_banned(str(det.get("InstrumentName") or ""))


def is_new_listing(code: str, today: date, xtdata: Any = None) -> bool:
    """新股首日检测: instrument OpenDate == 今日 (xtquant 本地数据, 零网络).

    08-20 dry-run 实证: N绿控 (301655, 上市首日 +282%) 凭新股公告入池且
    admitted, 极端涨幅污染池与均值统计; 新股首日无历史可参照且无涨跌
    限制, 不属策略可交易域 → 硬排除。OpenDate 缺失时回退名称 N 前缀
    (交易所首日命名规则); 检测失败按非新股处理 (不误杀)。
    """
    try:
        if xtdata is None:
            from xtquant import xtdata as _xt

            xtdata = _xt
        det = xtdata.get_instrument_detail(code) or {}
    except Exception as e:
        _warn_gate_degraded(
            "新股首日闸",
            f"元信息取数失败 code={code} today={today} → 按非新股放行 (该闸已暗): {e!r}",
            e,
        )
        return False
    return _detail_is_new_listing(det, today)


def _plain_code(code: str) -> str:
    """6 位裸码: 去掉 venue 后缀, 供黑名单键与 lookup 对齐."""
    return str(code or "").strip().split(".")[0]


def _name_is_banned(name: str) -> bool:
    """ST 族 + 含「退」: ST 前缀复用 a_share_market_rules.is_st_by_name 权威."""
    n = str(name or "").strip()
    if not n:
        return False
    from my_trader_pkg.adapters.common.a_share_market_rules import is_st_by_name

    return is_st_by_name(n) or ("退" in n)


def _detail_is_new_listing(det: dict[str, Any], today: date) -> bool:
    """与 is_new_listing 同一口径, 复用已取到的 instrument 详情, 避免二次 IO."""
    open_date = str(det.get("OpenDate") or "").strip()
    if len(open_date) == 8 and open_date.isdigit():
        return open_date == today.strftime("%Y%m%d")
    name = str(det.get("InstrumentName") or "").strip()
    return name.startswith("N")


_blacklist_cache: dict[str, tuple[float, dict[str, dict[str, Any]], bool]] = {}


def _load_blacklist_cached(path: Path | str) -> tuple[dict[str, dict[str, Any]], bool]:
    """返回 (entries, load_failed)，I/O 故障时沿用本进程上次核实的名单。"""
    p = Path(path)
    key = str(p)
    try:
        mtime = p.stat().st_mtime
        hit = _blacklist_cache.get(key)
        if hit and hit[0] == mtime:
            return hit[1], hit[2]
        raw = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("blacklist root must be object")
        entries_raw = raw.get("entries", [])
        if not isinstance(entries_raw, list):
            raise ValueError("blacklist entries must be list")
        entries: dict[str, dict[str, Any]] = {}
        for e in entries_raw:
            if not isinstance(e, dict):
                raise ValueError("blacklist entry must be object")
            code = _plain_code(str(e.get("code") or ""))
            if code:
                entries[code] = e
    except FileNotFoundError:
        _blacklist_cache.pop(key, None)
        return {}, False
    except OSError as e:
        hit = _blacklist_cache.get(key)
        _warn_gate_degraded(
            "黑名单闸",
            f"文件不可读 path={p}，已核名单缓存={'有' if hit is not None else '无'}，"
            "记 skipped=blacklist",
            e,
        )
        return (hit[1] if hit is not None else {}), True
    except (ValueError, TypeError, AttributeError) as e:
        # 原为每次调用都 WARNING: 损坏文件在批内逐票判定 (缓存 pop 后必重读) 会刷屏,
        # 且文案不带路径不可归因 → 收编到同一去重纪律 (级别仍 WARNING, 不降可观测性)。
        _warn_gate_degraded(
            "黑名单闸",
            f"加载失败 path={p} → 按空黑名单处理 (不拦截, 该闸已暗): {e!r}",
            e,
        )
        _blacklist_cache.pop(key, None)
        return {}, True
    _blacklist_cache[key] = (mtime, entries, False)
    return entries, False


def load_blacklist(path: Path | str) -> dict[str, dict[str, Any]]:
    """黑名单 {裸码: entry}, 带 mtime 缓存 (批内多条目重复判定的热路径).

    文件缺失或损坏返回空 dict。I/O 故障沿用已核缓存，由
    ``check_entry`` 将损坏和 I/O 故障记为 skipped=blacklist。
    """
    return _load_blacklist_cached(path)[0]


def check_blacklist(blacklist: dict[str, dict[str, Any]], code: str) -> bool:
    """scope 语义: all 全泳道禁入, live_candidate 禁实盘候选 (sim 泳道不受限)."""
    entry = blacklist.get(_plain_code(code))
    if not entry:
        return False
    scope = str(entry.get("scope") or "all")
    return scope in ("all", "live_candidate")


def _restricted_verdict(instrument_id: str | None) -> tuple[bool, bool]:
    """合规限制名单判定. 返回 (banned, skipped): BUY_BAN/TRADE_BAN 禁入,
    WATCH/SELL_BAN 不拦 (下单风控链另有语义); 名单管理器不可用记 skipped."""
    if not instrument_id:
        return False, True
    try:
        from my_trader_pkg.risk.restricted_list import (
            RestrictionType,
            get_restricted_list_manager,
        )

        result = get_restricted_list_manager().check(instrument_id=instrument_id, side="BUY")
        if result.allowed:
            return False, False
        rtype = str((result.details or {}).get("restriction_type") or "")
        return rtype in (
            RestrictionType.BUY_BAN.value,
            RestrictionType.TRADE_BAN.value,
            "BUY_BAN",
            "TRADE_BAN",
        ), False
    except Exception as e:
        _warn_gate_degraded(
            "合规限制名单闸",
            f"名单管理器不可用 instrument_id={instrument_id} → 跳过该闸 (记 skipped): {e!r}",
            e,
        )
        return False, True


def check_entry(
    cfg: Any,
    code: str,
    biz_date: date,
    *,
    store: Any = None,
    blacklist: dict[str, dict[str, Any]] | None = None,
    instrument_id: str | None = None,
    xtdata: Any = None,
) -> TradabilityVerdict:
    """分层挂载的准入判定 (初级池/中级池/高级池/部署预检/D1 共用).

    code 为 6 位裸码 (唯一匹配键); instrument_id 未显式传入时按
    ``route_plain_to_xt_symbol`` 权威解析 (禁硬编码路由).
    xtdata 可注入 (单测 / 批内复用); 默认惰性 import xtquant.
    """
    reasons: list[str] = []
    skipped: list[str] = []

    if blacklist is not None:
        bl = blacklist
    else:
        bl, bl_failed = _load_blacklist_cached(cfg.blacklist_path)
        if bl_failed:
            skipped.append("blacklist")
    if check_blacklist(bl, code):
        reasons.append(REASON_BLACKLIST)

    if instrument_id is None:
        route_note = ""
        route_exc: Exception | None = None
        try:
            from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

            instrument_id = route_plain_to_xt_symbol(code)
            if not instrument_id:
                route_note = "route_plain_to_xt_symbol 返 None (裸码不可无歧义路由)"
        except Exception as e:
            # 原为裸吞 (审计 F-13, 2026-09-12): 名称闸与合规限制闸**根本没进**
            # (下面 `if instrument_id and xt is not None` 短路), 既无 WARNING 也不走
            # _warn_gate_degraded 的任何分支 → 「三闸全暗」不可观测。降级方向不变
            # (2026-08-21 裁决「不因数据缺失误杀」), 只补可观测性 (本模块 §降级可观测纪律)。
            route_exc = e
            route_note = f"route_plain_to_xt_symbol 异常: {e!r}"
        if not instrument_id:
            _warn_gate_degraded(
                "可投性闸路由",
                f"instrument_id 解析失败 code={code} ({route_note or '未解析出 id'}) → "
                "名称闸 (ST/退市风险/新股首日) 与合规限制名单闸本次跳过 (消费侧见 skipped)",
                route_exc,
            )
    banned_restricted, restricted_skipped = _restricted_verdict(instrument_id)
    if banned_restricted:
        reasons.append(REASON_RESTRICTED)
    if restricted_skipped:
        skipped.append("restricted")

    xt = xtdata
    if xt is None:
        try:
            from xtquant import xtdata as _xt

            xt = _xt
        except Exception:
            xt = None
    name_checked = False
    if instrument_id and xt is not None:
        try:
            det = xt.get_instrument_detail(instrument_id) or {}
        except Exception as e:
            _warn_gate_degraded(
                "名称闸(ST/退市风险)",
                f"元信息取数失败 code={code} instrument_id={instrument_id} "
                f"→ 记 skipped=name (该闸已暗): {e!r}",
                e,
            )
            det = None
        if det:
            if _name_is_banned(str(det.get("InstrumentName") or "")) and REASON_ST not in reasons:
                reasons.append(REASON_ST)
            if _detail_is_new_listing(det, biz_date) and REASON_NEW_LISTING not in reasons:
                reasons.append(REASON_NEW_LISTING)
            name_checked = True

    # 可投域快照闸: 快照缺失/系统级降级 → 跳过派生闸 (SPEC §7.1 降级语义)
    if store is None:
        from my_trader_pkg.intel.store import IntelStore

        own = True
        store = IntelStore(cfg.db_path)
    else:
        own = False
    try:
        # 降级线单源 = cfg (审计 F-15, 2026-09-12: 原为 store 内硬编码 0.8)
        summary = _universe_summary_cached(
            store, biz_date, getattr(cfg, "universe_detail_coverage_floor", None)
        )
        if not summary.get("available") or summary.get("degraded"):
            # 原为**零日志**降级: 快照缺失/覆盖率 <80% 时四道派生闸
            # (suspended/illiquid/not_in_universe/listing_days) 全暗, 只 append
            # skipped —— 而生产调用点全部只读 banned/reasons, 于是「当日候选层
            # 退化为无个股级流动性/时长闸」这一 SPEC §7.1 事实完全不可见。
            _warn_gate_degraded(
                "可投域快照闸",
                "快照不可用或系统级降级 → 跳过 suspended/illiquid/not_in_universe/"
                f"listing_days 四闸, 记 skipped=universe (biz_date={biz_date.isoformat()} "
                f"available="
                f"{summary.get('available')} degraded={summary.get('degraded')} "
                f"coverage={summary.get('coverage')} reason={summary.get('reason')!r})",
                scope=biz_date.isoformat(),
            )
            skipped.append("universe")
        else:
            row = store.universe_row(biz_date, code)
            if row is None:
                reasons.append(REASON_NOT_IN_UNIVERSE)
            else:
                row_name = str(row.get("name") or "").strip()
                if _name_is_banned(row_name) and REASON_ST not in reasons:
                    reasons.append(REASON_ST)
                    name_checked = True
                if not row.get("in_investable"):
                    pass_through = REASONS_BANNED | {REASON_DETAIL_MISSING}
                    hit = [r for r in (row.get("excluded_reasons") or []) if r in pass_through]
                    extra = hit[0] if hit else REASON_NOT_INVESTABLE
                    if extra not in reasons:
                        reasons.append(extra)
    finally:
        if own:
            store.close()

    if not name_checked:
        skipped.append("name")

    if reasons:
        return TradabilityVerdict(banned=True, reasons=tuple(reasons), skipped=tuple(skipped))
    return TradabilityVerdict(banned=False, skipped=tuple(skipped))


__all__ = [
    "REASONS_BANNED",
    "TradabilityVerdict",
    "check_blacklist",
    "check_entry",
    "is_banned_name",
    "is_new_listing",
    "load_blacklist",
]
