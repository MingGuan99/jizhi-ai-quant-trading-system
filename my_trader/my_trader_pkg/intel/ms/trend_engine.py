"""ms 引擎 B: 趋势加速扫描 (SPEC 20260909 §7.3, P2) —— 自 ``ms.catalyst`` 拆出.

拆分 (2026-09-12 L3 大文件棘轮 ``python_large_files`` 清偿): ``catalyst.py``
回 1000 行内, 引擎 B 独立成模块; 函数体与语义**原样搬迁, 无行为变更**
(与 2026-09-10 ``ms.event`` 拆出同纪律)。

引擎 B (``run_ms_trend``, 周五盘后): 可投域 × 短窗动量/RPS/均线/量能 (ms.factors)
+ PEAD 代理 (mt.factors.pead_proxy 零外部依赖) + 催化证据 (mt.catalyst) →
五维评分 + 趋势型空间赔率 (ms.scoring) → ms_scores (trend_surge 路径) +
ms.scan 趋势型候选。业务日口径 = 数据日 D (与 ms_scan 同径)。P2 EPS 三情景
人工录入缺位 → 趋势型赔率全 None (诚实), 仅出 watch 不出 core。

权威收敛 (禁同语义双实现):
- 因子装载/覆盖率闸/数值工具 → 权威家仍在 ``ms.catalyst`` (懒导入消费);
- 短窗动量/RPS/均线/量能复用 ``ms.factors``; 评分/分型/赔率复用 ``ms.scoring``;
- PE 目标复用 ``ms.pe_target``; 跨泳道移交监控复用 ``ms.transfer``;
- 写库面复用 ``ms.pools`` 的产物路径/载荷哈希 (ms_scan 同口径).

兼容: ``ms.catalyst`` 保留 ``run_ms_trend`` 顶层再导出 (同一函数对象), 拆分前
消费方 (批装配/审计回归用例) 不迁移即续用; 新消费方一律从本模块导入。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import uuid
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.common.num_utils import to_finite_float
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.source_registry import business_day

# 日志名保持拆分前身份 "intel.ms.catalyst": 批日志与测试 caplog 过滤器按模块名
# 匹配, 拆分语义零改动 (与 event.py 另立 intel.ms.event 的选择不同, 此处优先保
# 运行期可观测性不变)。
logger = logging.getLogger("intel.ms.catalyst")

_TREND_HISTORY_BARS = 21  # 20 日动量需要业务日及前 20 根有效收盘柱。
MS_TREND_FAILURE_REASONS = {
    "universe_unavailable": "周趋势可投域快照缺失",
    "price_freshness_missing": "周趋势逐股末柱证据缺失",
    "price_feed_incomplete": "周趋势当日行情未到齐",
    "factor_pack_incomplete": "周趋势因子包覆盖不足",
    "history_coverage_incomplete": "周趋势历史行情覆盖不足",
}


def ms_trend_failure_path(cfg: Any, biz_date: _dt.date) -> Path:
    """周批输入核验失败原件，和同日可用周池分别保存。"""
    return cfg.ms_dir / f"ms_trend_{biz_date:%Y%m%d}.failure.json"


def _archive_previous(path: Path, label: str, id_field: str) -> None:
    """保全旧格式原件；新版原件按事件标识定位，不重复归档。"""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return
    event_id = None
    try:
        payload = json.loads(raw)
        event_id = payload.get(id_field) if isinstance(payload, dict) else None
    except (ValueError, UnicodeDecodeError):
        logger.warning("周趋势旧原件无法解析，按原始字节保全: %s", path.name)
    if (
        not isinstance(event_id, str)
        or len(event_id) != 32
        or any(c not in "0123456789abcdef" for c in event_id)
    ):
        # 旧版本曾以随机文件名重复归档；仅在接续旧原件时查内容去重。
        for existing in path.parent.glob(f"{path.stem}.*.json"):
            if existing.read_bytes() == raw:
                return
        event_id = hashlib.sha256(raw).hexdigest()
    archive = path.with_name(f"{path.stem}.{label}.{event_id}.json")
    try:
        atomic_write_file(archive, lambda tmp: tmp.write_bytes(raw), overwrite=False)
    except FileExistsError:
        if archive.read_bytes() != raw:
            raise ValueError(f"周趋势原件标识冲突: {archive.name}") from None


def _trend_market_sessions(
    biz_date: _dt.date, earliest: _dt.date
) -> tuple[_dt.date, ...] | Unknown:
    from my_trader_pkg.market.trading_session import forced_non_trading_days
    from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

    try:
        closed = forced_non_trading_days()
        sessions = get_xshg_calendar().sessions_in_range(earliest, biz_date)
        days = tuple(session.date() for session in sessions if session.date() not in closed)
    except (AttributeError, ImportError, TypeError, ValueError) as exc:
        logger.warning("周趋势上市期间交易日无法核验: %s", exc)
        return Unknown(f"周趋势上市期间交易日无法核验: {exc}")
    return days if days and days[-1] == biz_date else ()


def _trend_observed_days(
    code: str, record: Any, biz_date: _dt.date
) -> tuple[_dt.date, ...] | Unknown:
    if not isinstance(record, dict):
        return ()
    raw_days = record.get("bar_dates")
    closes = record.get("closes")
    if not isinstance(raw_days, (list, tuple)) or not isinstance(closes, (list, tuple)):
        return ()
    if not raw_days or len(raw_days) != len(closes):
        return ()
    if not all(
        (price := to_finite_float(raw)) is not None and price > 0
        for raw in closes[-_TREND_HISTORY_BARS:]
    ):
        return ()
    try:
        days = tuple(_dt.date.fromisoformat(day) for day in raw_days[-_TREND_HISTORY_BARS:])
    except (TypeError, ValueError) as exc:
        logger.debug("周趋势历史交易日格式错误 %s: %s", code, exc)
        return Unknown(f"周趋势历史交易日格式错误 {code}: {exc}")
    return days if days[-1] == biz_date and tuple(sorted(set(days))) == days else ()


def _trend_history_coverage(
    investable: list[dict[str, Any]],
    price_freshness: dict[str, Any],
    price_history: Any,
    biz_date: _dt.date,
) -> dict[str, int]:
    """核实可用于动量的实测历史，上市确实不足时以从上市日开始的全窗口为准。

    动量按最近 21 根实测收盘柱计算（``momentum_pctiles``），取数为 ``fill_data=False``，
    停牌日本就无柱：21 根柱全部落在官方交易日、末根为业务日即可证明覆盖，窗内缺口
    另计 ``history_gap_n`` 留痕。不足 21 根且无法由上市日解释的才算截断。
    """
    from my_trader_pkg.intel.market_data.daily_aux_inputs import parse_open_date

    stats = {
        "history_covered_n": 0,
        "history_gap_n": 0,
        "history_recent_listing_n": 0,
        "history_incomplete_n": 0,
    }
    eligible = {str(row["code"]): row for row in investable}
    history = price_history if isinstance(price_history, dict) else {}
    observations = {
        code: _trend_observed_days(code, history.get(code), biz_date)
        for code in eligible
        if price_freshness[code]["missing_reason"] is None
    }
    known = [days for days in observations.values() if not is_unknown(days) and days]
    oldest = min((days[0] for days in known), default=biz_date)
    market_days = _trend_market_sessions(biz_date, min(oldest, biz_date - _dt.timedelta(days=60)))
    if is_unknown(market_days):
        # 官方交易日不可核验时任何实测历史都无法证明覆盖，按不完整失败关闭。
        stats["history_incomplete_n"] += len(observations)
        return stats
    latest_sessions = market_days[-_TREND_HISTORY_BARS:]
    market_day_set = set(market_days)
    for code, observed in observations.items():
        if is_unknown(observed) or not observed or not market_day_set.issuperset(observed):
            stats["history_incomplete_n"] += 1
            continue
        if len(observed) == _TREND_HISTORY_BARS:
            stats["history_covered_n"] += 1
            stats["history_gap_n"] += int(observed != latest_sessions)
            continue
        try:
            listed = parse_open_date(code, eligible[code].get("listing_date"))
        except ValueError as exc:
            logger.warning("周趋势无法确认上市日: %s", exc)
            stats["history_incomplete_n"] += 1
            continue
        if (
            len(latest_sessions) == _TREND_HISTORY_BARS
            and listed in latest_sessions
            and observed == latest_sessions[latest_sessions.index(listed) :]
        ):
            stats["history_recent_listing_n"] += 1
        else:
            stats["history_incomplete_n"] += 1
    return stats


def _trend_input_failure(
    cfg: Any, biz_date: _dt.date, reason: str, message: str, stats: dict[str, Any]
) -> dict[str, Any]:
    receipt = ms_trend_failure_path(cfg, biz_date)
    event_id = uuid.uuid4().hex
    payload = {
        "date": biz_date.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "reason": reason,
        "stats": stats,
        "event_id": event_id,
    }
    _archive_previous(receipt, "event", "event_id")
    event = receipt.with_name(f"{receipt.stem}.event.{event_id}.json")
    atomic_write_json(event, payload, overwrite=False)
    atomic_write_json(receipt, payload)
    logger.warning("%s", message)
    return {
        "ok": False,
        "degraded": True,
        "message": message,
        "stats": stats,
        "failure_receipt": str(receipt),
    }


def _trend_odds(
    cfg: Any,
    *,
    price: float | None,
    eps: float | None,
    hyp_eps: dict[str, float | None] | None,
    industry_pe_median: float | None = None,
    own_pe_p75: float | None = None,
    own_pe_p10: float | None = None,
) -> tuple[dict[str, float | None], float | None]:
    """趋势型短窗三乘数 (§6.3, 2026-09-11 P4 接线): EPS 三情景人工录入 (hyp_eps)
    + PE 目标 = ``ms.pe_target.pe_target_for`` 单实现 —— PE_up = min(SW1 行业
    中枢 × 动量溢价, 自身 3 年 PE_TTM 分位 p75), PE_bear = 自身 p10 (TTM 滚动
    四季口径, 裁决 2026-09-11); 双源缺 → 退当前 PE (price/eps) 机械代理并在
    返回 ups 附 degraded 标记. 任一缺 → 对应情景 None (诚实, 不编造).
    返回 (ups, odds_ratio); odds = bull/|bear| (bear < 0 才有值)."""
    if not hyp_eps or price is None or price <= 0:
        return {"bull": None, "neutral": None, "bear": None}, None
    from my_trader_pkg.intel.ms.pe_target import pe_target_for
    from my_trader_pkg.intel.ms.scoring import trend_multiplier

    pe_self = None
    if eps is not None and eps > 0:
        pe_self = round(price / eps, 4)
    pe = pe_target_for(
        industry_pe_median=industry_pe_median,
        own_pe_p75=own_pe_p75,
        own_pe_p10=own_pe_p10,
        current_pe=pe_self,
        momentum_premium=float(cfg.ms_pe_momentum_premium),
    )
    ups = trend_multiplier(
        eps_bull=hyp_eps.get("bull"),
        eps_neutral=hyp_eps.get("neutral"),
        eps_bear=hyp_eps.get("bear"),
        pe_target=pe["pe_up"],
        pe_bear=pe["pe_bear"],
        price=price,
    )
    if pe["pe_up_degraded"] or pe["pe_bear_degraded"]:
        ups = {
            **ups,
            "pe_up_degraded": bool(pe["pe_up_degraded"]),
            "pe_bear_degraded": bool(pe["pe_bear_degraded"]),
        }
    odds = None
    bull = ups.get("bull")
    bear = ups.get("bear")
    if bull is not None and bear is not None and bear < 0:
        odds = round(bull / abs(bear), 4)
    return ups, odds


def run_ms_trend(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    factor_loader: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """ms_trend 批 (SPEC §7.3): 可投域 × 引擎 B 趋势因子 → 五维评分 + 空间赔率
    → ms_scores (trend_surge) + ms.scan 趋势型文件. P2 EPS 情景缺位 → 赔率全 None
    (仅 watch, 不出 core; 诚实降级).

    业务日口径 (2026-09-11 审计 N14; 2026-09-30 R1 收口): 唯一生成者 source_registry.business_day(today)（日历日） —— 五批
    同口径 = **数据日 D** (刚收盘交易日, 与 ``run_ms_scan`` 同径), 候选域取 D 快照.
    universe 快照 16:10 落盘盖的 biz_date 是**目标日 D+1** (次日配置语义), 不得用于
    定本批 biz_date —— 会与同晚 ms_review/ms_validate 的 D 口径错位 (产物当晚报废).

    收盘窗口 (MS-N11, 2026-11-29): 趋势产物是「该业务日盘后信号」, 只允许在**已完成
    交易日**生成。仅约束 ``today=None`` 自动路径 (生产周五 18:55 / 盘中重跑); 显式
    ``today`` (历史回放/补跑/测试) 视为调用方人工确认, 与 ``run_ms_scan`` 债-22 同口径,
    历史写权另由 MS-N10 的「同日产物已存在」核验把守。判据复用同一规则: 交易日走
    ``trading_session.is_trading_day`` (日历, 禁 weekday 近似), 收盘时刻取
    ``market_data_sync_gate.MARKET_CLOSE`` 单源; 不以 freshness 代替 —— 完整历史同样
    满足 freshness, 它只证明数据新旧/覆盖, 不是「盘后」证明。
    """
    # 宿主模块 (ms.catalyst) 的覆盖率闸/装载器/数值工具: 懒导入 —— 既防模块级
    # 循环引用 (event.py 同例), 也保持测试 monkeypatch
    # ``catalyst._default_ms_factor_loader`` 的调用期解析语义 (顶层 import 会在
    # 导入期绑定, 补丁失效).
    from my_trader_pkg.intel.market_data_sync import feed_freshness
    from my_trader_pkg.intel.market_data_sync_gate import MARKET_CLOSE
    from my_trader_pkg.intel.ms.catalyst import (
        _default_ms_factor_loader,
        _num,
        pack_coverage_gate,
    )
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash
    from my_trader_pkg.intel.ms.scoring import watch_gate
    from my_trader_pkg.intel.ms.transfer import monitor_tags, read_transfer_monitor
    from my_trader_pkg.intel.store import IntelStore

    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        # 数据日钉定 = 刚收盘交易日 D, 非「最新快照日」(16:10 后指向 D+1, 见 docstring).
        auto_now = now_cn() if today is None else None
        biz_date = business_day(today, now=auto_now)
        # 日级收盘窗口 (MS-N11): ms 日频产物是「该业务日盘后信号」, 盘中/非交易日
        # 自动重跑不得落盘。判据与 ``run_ms_scan`` 债-22 同一规则: 交易日走日历
        # (调休交易日亦正确, 禁 weekday 近似), 且已收盘 (``MARKET_CLOSE`` 单源);
        # 复用一个时钟读数, 避免跨零点/跨 15:00 两次取钟不一致。显式 today 由调用方
        # 人工确认 (历史写权见 MS-N10), 不在此拦截。
        if auto_now is not None:
            from my_trader_pkg.market.trading_session import is_trading_day

            trading_day = is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10)))
            closed = biz_date < auto_now.date() or (
                biz_date == auto_now.date() and auto_now.time().replace(tzinfo=None) >= MARKET_CLOSE
            )
            if not (trading_day and closed):
                return {
                    "ok": False,
                    "degraded": True,
                    "message": (
                        f"目标交易日 {biz_date.isoformat()} "
                        + ("非交易日" if not trading_day else "尚未收盘")
                        + ", 禁止生成盘后趋势信号 (ms_trend 保留当日旧结论不撤回)"
                    ),
                    "stats": {
                        "gate": "daily_close_window",
                        "biz_date": biz_date.isoformat(),
                        "trading_day": trading_day,
                        "closed": closed,
                    },
                }
        rows = st.universe_rows(biz_date)
        if not rows:
            # 无可投域快照 ≠ 当日无评分结论: 不撤回当日已有数据 (24h 审计
            # 20260910 P2-1 修复, 原实现先删后报).
            return _trend_input_failure(
                cfg,
                biz_date,
                "universe_unavailable",
                f"无可投域快照 ({biz_date.isoformat()}), ms_trend 拒绝空跑",
                {},
            )
        investable = [r for r in rows if r.get("in_investable")]
        codes = [str(r["code"]) for r in investable]
        loaded = (
            _default_ms_factor_loader(
                cfg, st, codes, codes, biz_date=biz_date, require_current_price=True
            )
            if factor_loader is None
            else factor_loader(cfg, st, codes, codes, biz_date=biz_date)
        )
        packs = (loaded or {}).get("packs") or {}
        # 数据面新鲜度闸 (2026-09-13 立项补缺): 引擎 B 此前只有「有无」判据 (覆盖率闸 /
        # 装载器 data_state), 缺「新旧」—— 陈旧但**非空**的行情会照常全量覆盖当日评分。
        # 2026-09-11 生产实证: 引擎 A 因陈旧面拒写当日报废, 同晚引擎 B 仍评出 4176 只
        # (陈旧价 × 当日戳)。判据唯一实现 = ``market_data_sync.feed_freshness``
        # (与 ms_scan 入口闸同一函数, 禁内联第二套); 材料 = 装载器供给的逐码**有效段
        # 末根真实 bar 日** (``feed_day_counts``, 当日模式)。判据值落 stats (含通过态,
        # 禁从结果反推 §2.6)。
        # 材料缺席、None 与空 dict 均无可验证行情面，一律过判据并拒写。
        # 空 dict 判 ``sample_n=0`` → 不 ok →
        # 拒写: 「可投域为空 / 路由全失败」与「取数失败」同属**不可区分形态**, 按
        # pool_write_retract_guard.md §0 不得当空结论撤回 —— 引擎 A 对同一数据面同样
        # 拒写, 两引擎结论必须一致 (2026-09-13 盲审 P2: 原 ``or {}`` + 真值判断把「键
        # 缺席」与「键为空」混同 → 空可投域日会清空当日旧分且报 ok=True)。
        loaded_map = loaded or {}
        feed_counts = loaded_map.get("feed_day_counts") or {}
        fresh = feed_freshness(feed_counts, biz_date.strftime("%Y%m%d"), expected_n=len(set(codes)))
        feed_stats = {
            "feed_day": fresh["feed_day"],
            "fresh_n": fresh["fresh_n"],
            "coverage_n": fresh["sample_n"],
            "coverage_ratio": fresh["coverage"],
        }
        price_freshness = loaded_map.get("price_freshness")
        check_history = factor_loader is None or "trend_price_history" in loaded_map
        if (check_history or price_freshness is not None) and (
            not isinstance(price_freshness, dict) or not set(codes).issubset(price_freshness)
        ):
            return _trend_input_failure(
                cfg,
                biz_date,
                "price_freshness_missing",
                f"缺少逐股末柱证据 ({biz_date.isoformat()}), ms_trend 保留当日旧数据不撤回",
                {"investable_n": len(codes), "scored_n": 0, **feed_stats},
            )
        if not fresh["ok"]:
            return _trend_input_failure(
                cfg,
                biz_date,
                "price_feed_incomplete",
                f"{fresh['message']} ({biz_date.isoformat()}), ms_trend 保留当日旧数据不撤回",
                {"investable_n": len(codes), "scored_n": 0, **feed_stats},
            )
        # 覆盖率闸 (2026-09-11 审计 N4; 2026-09-12 复核修正): 分子 = 取数失败
        # (无 pack 键 ∪ 数据面空, 由 loader 的 data_state 判别), 超阈值整批不替换;
        # 阈值内照常替换 + 留痕. 判据值随 cov 落 stats/message (禁从结果反推, §2.6).
        cov = pack_coverage_gate(codes, packs)
        if not cov["ok"]:
            return _trend_input_failure(
                cfg,
                biz_date,
                "factor_pack_incomplete",
                f"{cov['message']} ({biz_date.isoformat()}), ms_trend 保留当日旧数据不撤回",
                {
                    "investable_n": len(codes),
                    "scored_n": 0,
                    # 与引擎 A 同键位 (原实现只在成功路径留痕, 拦截时判据值不可考)
                    "missing_pack_n": cov["missing_n"],
                    "missing_pack_ratio": cov["ratio"],
                    "pack_key_missing_n": cov["pack_key_missing_n"],
                    "pack_no_data_n": cov["no_data_n"],
                },
            )
        if cov["missing_n"]:
            # 少量取数失败不静默 (失败码另有 admission no_factor_pack 留痕); 两形态分列
            logger.warning(
                "ms_trend 部分取数失败: %d/%d 只 (无pack %d + 数据面空 %d), 照常替换",
                cov["missing_n"],
                len(codes),
                cov["pack_key_missing_n"],
                cov["no_data_n"],
            )

        history_stats: dict[str, int] = {}
        # check_history 时上方已拒收非 dict 的末柱证据，此处仅供类型收窄。
        if check_history and isinstance(price_freshness, dict):
            history_stats = _trend_history_coverage(
                investable, price_freshness, loaded_map.get("trend_price_history"), biz_date
            )
            if history_stats["history_incomplete_n"]:
                return _trend_input_failure(
                    cfg,
                    biz_date,
                    "history_coverage_incomplete",
                    (
                        f"ms_trend 历史行情覆盖不足 ({biz_date.isoformat()}，"
                        f"{history_stats['history_incomplete_n']} 只)，保留最后有效周池"
                    ),
                    {
                        "investable_n": len(codes),
                        "scored_n": 0,
                        **feed_stats,
                        **history_stats,
                    },
                )

        scored: list[dict[str, Any]] = []
        scored_rows: list[dict[str, Any]] = []
        admission: list[tuple[str, str, str, str, str, str]] = []
        price_ineligible: dict[str, dict[str, Any]] = {}
        # 跨泳道移交监控打标 (§8.5, 2026-09-10 补缺): 读当日 ms_scan 落盘的监控
        # 提示 (mt/lt.watch 短窗加速), 只打标不加分、不改池成员
        transfer_tags = monitor_tags(read_transfer_monitor(cfg, biz_date))
        # 趋势型 EPS 三情景: 从 active trend_surge 假设装配 (人工录入, 禁止自动
        # 预测 — SPEC §6.3; 2026-09-10 补缺: 原实现恒 None, 引擎 B 永不进 core)
        from my_trader_pkg.intel.ms.review import _hypothesis_visible

        hyp_eps_by_code: dict[str, dict[str, float | None]] = {}
        hyp_key_by_code: dict[str, str] = {}
        for h in st.ms_hypotheses_list(status="active"):
            if h.get("path_type") != "trend_surge":
                continue
            # PIT 唯一权威 = review._hypothesis_visible (created <= updated <= biz_date):
            # 旧实现只查 created_at, 修订过的假设 (updated_at 后移) 在历史回跑会把
            # 未来修订值落进历史评分行 (2026-09-11 审计 E2).
            if not _hypothesis_visible(h, biz_date):
                continue
            hc = str(h.get("code") or "").split(".")[0]
            if len(hc) != 6 or not hc.isdigit():
                continue
            # 同码多 active 假设不得静默 last-write-wins (2026-09-11 审计 E3):
            # 取修订时间最新者并告警留痕, 评分行取用哪个假设可审计.
            key = str(h.get("updated_at") or h.get("created_at") or "")
            if hc in hyp_eps_by_code:
                logger.warning(
                    "同码多 active trend_surge 假设 (%s): 取修订最新者 (旧键 %s / 新键 %s)",
                    hc,
                    hyp_key_by_code.get(hc),
                    key,
                )
                if key <= hyp_key_by_code.get(hc, ""):
                    continue
            hyp_key_by_code[hc] = key
            hyp_eps_by_code[hc] = {
                "hypothesis_id": h.get("hypothesis_id"),
                "bull": _num(h.get("eps_bull")),
                "neutral": _num(h.get("eps_neutral")),
                "bear": _num(h.get("eps_bear")),
            }
        # 自身 3 年 PE_TTM 分位 (§6.3, 2026-09-11 P4 接线): 只对有人工 EPS 假设
        # 的票算 (赔率真实消费方; 全可投域 5200 只 × 800 bar 取数与周批预算不成
        # 比例) —— 逐票 1d 收盘+日期 × 披露日生效的 TTM EPS, p75/p10 供
        # ``_trend_odds`` 消费; 取数失败/样本不足 → None (诚实降级).
        own_pe_by_code: dict[str, dict[str, float | None]] = {}
        if hyp_eps_by_code:
            from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
            from my_trader_pkg.intel.ms.pe_target import load_close_dates, own_pe_percentiles

            hyp_syms: list[str] = []
            sym_of: dict[str, str] = {}
            for c in hyp_eps_by_code:
                try:
                    s = route_plain_to_xt_symbol(c)
                except Exception:
                    s = ""
                if s:
                    hyp_syms.append(s)
                    sym_of[s] = c
            close_dates = load_close_dates(hyp_syms, as_of=biz_date) if hyp_syms else {}
            hist_map_hyp: dict[str, list[dict[str, Any]]] = {}
            if hyp_syms:
                try:
                    from my_trader_pkg.intel.mt import factors as mtf

                    hist_map_hyp = mtf.load_financial_history(hyp_syms, as_of=biz_date)
                except Exception as e:
                    logger.warning("假设票财务历史装载失败, 自身 PE 分位降级: %s", str(e)[:120])
            for sym, (hist_closes, hist_dates) in close_dates.items():
                plain = sym_of.get(sym) or str(sym).split(".")[0]
                own_pe_by_code[plain] = own_pe_percentiles(
                    hist_closes, hist_dates, hist_map_hyp.get(sym) or []
                )
            for c in hyp_eps_by_code:
                own_pe_by_code.setdefault(c, {"p10": None, "p75": None})
        for code in codes:
            candidate_evidence: dict[str, Any] = {"engine": "trend"}
            if price_freshness is not None:
                price = price_freshness[code]
                candidate_evidence["price_freshness"] = price
                reason = price["missing_reason"]
                if reason is not None:
                    price_ineligible[code] = price
                    admission.append(
                        (
                            biz_date.isoformat(),
                            "ms_scan",
                            code,
                            "rejected",
                            reason,
                            json.dumps(candidate_evidence, ensure_ascii=False, allow_nan=False),
                        )
                    )
                    continue
            pack = packs.get(code)
            if pack is None:
                admission.append(
                    (
                        biz_date.isoformat(),
                        "ms_scan",
                        code,
                        "rejected",
                        "no_factor_pack",
                        # engine 归因 (2026-09-13 审计 F-07): 本引擎全部留痕同口径带
                        # engine —— 三引擎同写 pool_layer="ms_scan" 而自然键不含
                        # engine 维, 同码同决策后写覆盖先写后靠本键归因 (裁决见
                        # store.log_admissions docstring)。
                        json.dumps(candidate_evidence, ensure_ascii=False, allow_nan=False),
                    )
                )
                continue
            dims = pack.get("dims") or {}
            factors = pack.get("factors") or {}
            from my_trader_pkg.intel.ms.scoring import DIMS, five_dim_score

            scored_dims, total, missing = five_dim_score(cfg, dims, "trend_surge")
            if total is None:
                admission.append(
                    (
                        biz_date.isoformat(),
                        "ms_scan",
                        code,
                        "rejected",
                        "insufficient_factors",
                        json.dumps(
                            {**candidate_evidence, "missing": missing},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                )
                continue
            # 趋势型空间赔率 (§6.3): EPS 三情景人工录入 (hyp_eps) 消费重算,
            # PE 目标机械代理 (当前 PE); 均缺 → 全 None (诚实)
            ups, odds_ratio = _trend_odds(
                cfg,
                price=factors.get("price"),
                eps=factors.get("eps"),
                hyp_eps=hyp_eps_by_code.get(code),
                industry_pe_median=_num(factors.get("industry_pe_median")),
                own_pe_p75=(own_pe_by_code.get(code) or {}).get("p75"),
                own_pe_p10=(own_pe_by_code.get(code) or {}).get("p10"),
            )
            ok, reason = watch_gate(cfg, total)
            payload = {
                **candidate_evidence,
                "dims": {dim: scored_dims.get(dim) for dim in DIMS},
                "missing": missing,
                "mom20": factors.get("mom20"),
                "mom60": factors.get("mom60"),
                "rps120": factors.get("rps120"),
                "rps250": factors.get("rps250"),
                "dd_52w_pct": factors.get("dd_52w_pct"),
                "ma_bull": factors.get("ma_bull"),
                "volume_ratio": factors.get("volume_ratio"),
                "np_accel": factors.get("np_accel"),
                "eps": factors.get("eps"),
                "lhb_inst_net_wan": factors.get("lhb_inst_net_wan"),
                "pead": factors.get("pead"),
                "theme_id": factors.get("theme_id"),
                "upside_bull": ups.get("bull"),
                "upside_neutral": ups.get("neutral"),
                "downside_bear": ups.get("bear"),
                "eps_ttm": factors.get("eps_ttm"),
                "industry": factors.get("industry"),
                "industry_pe_median": factors.get("industry_pe_median"),
                "own_pe_p75": (own_pe_by_code.get(code) or {}).get("p75"),
                "own_pe_p10": (own_pe_by_code.get(code) or {}).get("p10"),
                "pe_up_degraded": ups.get("pe_up_degraded"),
                "pe_bear_degraded": ups.get("pe_bear_degraded"),
                "env_coeff": 0.2,  # 趋势型仅盘后, 情绪闸系数由 ms_scan 当日读出
            }
            dims_up: dict[str, float | None] = {k: v for k, v in scored_dims.items()}
            scored_rows.append(
                {
                    "code": code,
                    "path_type": "trend_surge",
                    "dims": dims_up,
                    "total_score": total,
                    "upside_u": ups.get("neutral"),
                    "downside_d": ups.get("bear"),
                    "odds_ratio": odds_ratio,
                    "env_coeff": 0.2,
                    "payload": payload,
                }
            )
            scored.append(
                {
                    "code": code,
                    "total_score": total,
                    "missing": missing,
                    "payload": payload,
                    "eligible": ok,
                    "reason": reason,
                }
            )

        scored.sort(key=lambda r: (-r["total_score"], r["code"]))
        top = scored[: cfg.ms_primary_hard_cap]
        entries: list[dict[str, Any]] = []
        for i, r in enumerate(top):
            admitted = r["eligible"] and i < cfg.ms_primary_soft_cap
            entry: dict[str, Any] = {
                "code": r["code"],
                "reviews": {
                    "ms_trend": {
                        "score": r["total_score"],
                        "dims": r["payload"]["dims"],
                        "path_type": "trend_surge",
                        "missing": r["missing"],
                    }
                },
                "final": {
                    "admitted": admitted,
                    "needs_review": bool(r["missing"]) or not admitted,
                    "notes": (
                        "趋势型初筛 (EPS 情景缺位, 赔率待人工录入)"
                        if r["eligible"]
                        else f"五维评分未达 watch 门槛: {r['reason']}"
                    ),
                },
            }
            # 跨泳道移交监控打标 (2026-09-11 审计 N12): 与 ms_scan 同径落
            # ``reviews.ms_transfer`` (只打标不加分), 不进 ``ms_scores.payload``
            # —— payload 整行进 review_binding.score_hash, 标签一变同日 approve
            # 即误报 review_binding_changed (旧落点).
            if "price_freshness" in r["payload"]:
                entry["reviews"]["ms_trend"]["price_freshness"] = r["payload"]["price_freshness"]
            tag = transfer_tags.get(r["code"])
            if tag:
                entry["reviews"]["ms_transfer"] = tag
            entries.append(entry)
            admission.append(
                (
                    biz_date.isoformat(),
                    "ms_scan",
                    r["code"],
                    "admitted" if admitted else "rejected",
                    r["reason"] if not r["eligible"] else ("cap_overflow" if not admitted else ""),
                    json.dumps(
                        {"score": r["total_score"], "engine": "trend"},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            )
        # 评分全量原子替换；空批也清除本引擎旧分，不删除另一引擎当日评分。
        # SM-2（2026-12-01）：同日有效重跑在同一事务内写台账后，撤回本引擎上一轮
        # admitted、本轮不再准入的旧行 —— MS-05 只接了板型引擎，``log_admissions``
        # 的自然键含 decision，码由 admitted 变 rejected 时旧行会永久残留并被
        # ``cohort.admission_events``「admitted 优先」继续计为准入。``engine`` 维过滤
        # 保证板型/事件引擎与他日的行不被本引擎撤回；输入故障早退路径不撤回
        # （数据故障 ≠ 空结论，见 pool_write_retract_guard §0）。
        snapshot_id = uuid.uuid4().hex
        degraded = (
            len(scored) < (len(codes) - history_stats.get("history_recent_listing_n", 0)) * 0.5
        )
        rerun_retracted: list[str] = []
        with st.publication_transaction():
            st.ms_scores_replace(biz_date, engine="trend", rows=scored_rows, _commit=False)
            st.log_admissions(admission, _commit=False)
            if not degraded:
                rerun_retracted = st.retract_rerun_admissions(
                    biz_date,
                    "ms_scan",
                    {str(row[2]) for row in admission if str(row[3]) == "admitted"},
                    reason="rerun_not_reproduced",
                    trace={
                        "retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat(),
                        "scan_id": snapshot_id,
                    },
                    engine="trend",
                    _commit=False,
                )
        if rerun_retracted:
            logger.info(
                "ms_trend 同日重跑撤回上一轮旧准入 %d 只: %s",
                len(rerun_retracted),
                rerun_retracted,
            )
        cfg.ms_dir.mkdir(parents=True, exist_ok=True)
        path = ms_pool_file_path(cfg, "trend", biz_date)
        payload = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "snapshot_id": snapshot_id,
            "meta": {
                "engine": "ms.trend",
                "llm_enabled": False,
                "shadow": bool(cfg.ms_shadow),
                "price_ineligible": price_ineligible,
            },
            "payload_hash": payload_hash(entries),
            "entries": entries,
        }
        _archive_previous(path, "success", "snapshot_id")
        snapshot = path.with_name(f"{path.stem}.success.{snapshot_id}.json")
        atomic_write_json(path, payload)
        # 成功原件只能在 canonical 正式替换之后可见；崩溃时下次替换前会补存。
        atomic_write_json(snapshot, payload, overwrite=False)
        return {
            "ok": True,
            # 已核实的真新股不可评分属有效空，只从降级判据的分母中豁免。
            "degraded": degraded,
            "message": f"ms_trend 完成: 可投域 {len(codes)} 只, 趋势评分 {len(scored)} 只 → {path} (影子观察期)",
            "stats": {
                "investable_n": len(codes),
                "scored_n": len(scored),
                "price_ineligible_n": len(price_ineligible),
                # 同日重跑撤回的旧准入码（升序）；首跑恒空
                "rerun_retracted": rerun_retracted,
                "snapshot_id": snapshot_id,
                # 新鲜度判据值 (通过态也落, 禁从结果反推 §2.6); 与 ms_scan 同键位
                **feed_stats,
                **history_stats,
                # 判据值可核 (§2.6): 取数失败总数 + 两形态分解; ratio 精度单点定在闸内
                "missing_pack_n": cov["missing_n"],
                "missing_pack_ratio": cov["ratio"],
                "pack_key_missing_n": cov["pack_key_missing_n"],
                "pack_no_data_n": cov["no_data_n"],
                "transfer_monitor_n": len(transfer_tags),
                "transfer_tagged_n": sum(1 for e in entries if e["reviews"].get("ms_transfer")),
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()
