"""中线池验证周批 (SPEC 20260908 §10.1): 分层 cohort / 翻倍兑现率 / 信号命中率
/ 五维 IC / 随机基线 / 回撤治理 + 大盘方向闸记录 (§9.3).

全部指标复用 cohort 骨架 (fwd_returns 1/5 日口径) 并扩展中线月线口径
(20/60/120/250 交易日 close 口径); 样本不足一律 insufficient_sample 诚实
标记 (不产出结论, 不占位数字); 随机基线同可投域随机抽同规模, 种子固定
(20260908) 保证可重算. 产物 mt_dir/validation/mt_validate_YYYYMMDD.json
(含 payload_hash 幂等哈希) + mt_market_gate_YYYYMMDD.json (§9.3 只记录).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from functools import partial
from types import SimpleNamespace
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import cn_trading_day

# 准入事件聚合 (同日同码去重 + admitted 优先) 单一权威, 与 ms.validate 同源转发;
# 本模块分层块原为同缺陷的第三份逐行 append 实现 (2026-09-11 收敛)。
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.cohort import admission_events, symbol_fwd_window
from my_trader_pkg.intel.mt.catalyst import SIGNAL_TYPES
from my_trader_pkg.intel.mt.pools import payload_hash
from my_trader_pkg.intel.stats_common import mean as mean, spearman

from my_trader_pkg.intel.validation_common import (
    dimension_ic,
    optional_market_sdk,
    random_baseline,
    sdk_heartbeat_health,
    validation_state,
)

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.mt.validate")

# 分层统计覆盖的池层 (SPEC §10.1: mt.scan/watch/core 各层)
_MT_LAYERS = ("mt_scan", "mt_watch", "mt_core")

# 随机基线固定种子 (§10.1: 同可投域随机抽同规模, 种子固定保证可重算)
_BASELINE_SEED = 20260908

# §10.1 样本门槛 (可被 cohort_min_events 覆盖, 与父 SPEC §9.2 同口径)
_HORIZONS = (("fwd1", 1), ("fwd20", 20), ("fwd60", 60), ("fwd120", 120), ("fwd250", 250))
_FWD_KEYS = tuple(k for k, _ in _HORIZONS)

# 翻倍兑现率样本门槛 (§10.1: 满 12 月样本 ≥10 才出结论)
_DOUBLE_MIN_SAMPLES = 10
# 信号命中率样本门槛 (§10.1: 每类信号 ≥30 次)
_SIGNAL_MIN_SAMPLES = 30
# 五维 IC 样本门槛 (§10.1: ≥30 个重评样本)
_IC_MIN_SAMPLES = 30
_IC_KEYS = ("fwd20", "fwd60", "fwd120")
_IC_DIMS = ("dim_momentum", "dim_earnings", "dim_catalyst", "dim_valuation", "dim_flow")
# 回撤治理样本门槛 (§10.1: price_stop 触发样本 ≥30)
_EXIT_MIN_SAMPLES = 30
# 兑现率历史覆盖口径 (§10.1「满 12 月样本 ≥10 才出结论」): 只作「历史不足」分态诊断,
# 不改变既有的 365 天成熟闸与 _DOUBLE_MIN_SAMPLES 门槛。
_DOUBLE_REQUIRED_MONTHS = 12
# 显式历史回补产物的文件名后缀，权威生产者见 historical_pool_artifacts.historical_pool_path。
_BACKFILL_SUFFIX = ".historical.json"

# 信号超额基准 = 沪深300指数 (§10.1)。必须用带 .SH 后缀的指数本体: 裸码 "000300"
# 经 route_plain_to_xt_symbol 会被当深市个股前缀误路由为 "000300.SZ" (取不到指数)。
_BENCH_INDEX_SYM = "000300.SH"


def _as_mapping(value: Any) -> dict[str, Any]:
    """把行内 JSON 载荷统一成 dict；非法/非对象一律空 dict（不炸批）。"""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        parsed: Any = None
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            # 非静默吞异常(棘轮 code_debt_fail_open_returns): 留痕后按空 dict 处理
            logger.debug("行内 payload 非合法 JSON, 按空 dict 处理: %r", value[:200])
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _backfill_marker(row: dict[str, Any]) -> str | None:
    """识别「历史回补」身份；命中返回判据名，否则 None。

    回补件身份 = ``.historical.json`` / ``historical_backfill=true`` /
    ``run_kind=backfill`` / ``snapshot_id=backfill:*`` /
    ``meta.snapshot_phase=historical_backfill``（pool_contract C1-a 与
    ``historical_pool_artifacts.seal_historical`` 的生产者口径）。兼容两种载体：
    行顶层字段，或行内 ``payload`` 的 JSON 字符串/已解析 dict。
    """
    payload = _as_mapping(row.get("payload"))
    for source in (row, payload):
        if source.get("historical_backfill") is True:
            return "historical_backfill"
        if source.get("run_kind") == "backfill":
            return "run_kind"
        snapshot_id = str(source.get("snapshot_id") or "")
        if snapshot_id.startswith("backfill:") or snapshot_id.lower().endswith(_BACKFILL_SUFFIX):
            return "snapshot_id"
        meta = source.get("meta")
        if isinstance(meta, dict) and meta.get("snapshot_phase") == "historical_backfill":
            return "snapshot_phase"
    return None


def _split_backfill_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """剔除历史回补行并计数（回补是修复/研究语义，不进兑现率/晋级统计）。"""
    kept: list[dict[str, Any]] = []
    excluded = 0
    for row in rows:
        if _backfill_marker(row) is not None:
            excluded += 1
            continue
        kept.append(row)
    return kept, excluded


def _backfill_marked_events(store: Any, pool_layer: str) -> set[tuple[_dt.date, str]]:
    """准入留痕中带历史回补身份的事件键。

    只做身份过滤，不聚合、不去重——事件口径的唯一权威仍是
    ``cohort.admission_events``；本函数仅把回补行从晋级统计里识别出来
    （pool_contract C1-a 第 4 条）。
    """
    try:
        rows = store.admission_rows(pool_layer=pool_layer)
    except (AttributeError, TypeError):
        return set()
    marked: set[tuple[_dt.date, str]] = set()
    for row in rows:
        if not isinstance(row, dict) or _backfill_marker(row) is None:
            continue
        try:
            day = _dt.date.fromisoformat(str(row.get("biz_date") or "")[:10])
        except ValueError:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 脏日期跳过但留痕
            logger.debug("回补行 biz_date 不可解析, 跳过: %r", row.get("biz_date"))
            continue
        code = str(row.get("code") or "")
        if code:
            marked.add((day, code))
    return marked


def _months_elapsed(start: _dt.date | None, end: _dt.date) -> int:
    """日历整月数（未满月不进位），用于「已覆盖月数」诊断。"""
    if start is None or start > end:
        return 0
    months = (end.year - start.year) * 12 + (end.month - start.month)
    if end.day < start.day:
        months -= 1
    return max(months, 0)


def _return_symbol(code: str) -> str | None:
    """保留已带交易所后缀的标的，特别是沪深 300 指数。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    if str(code).upper().endswith((".SH", ".SZ", ".BJ")):
        return str(code)
    try:
        return route_plain_to_xt_symbol(code)
    except Exception as exc:
        logger.debug("mt_validate 前向收益代码路由异常: %s %r", code, exc)
    # 路由失败 = 该码取数不可知（非「确认无收益」）：交调用方按数据缺失跳过。
    return None


def _signal_fwd60_fn(xtdata: Any, *, as_of: _dt.date) -> Callable[[str, _dt.date], float | None]:
    """仅信号验证使用同一市场交易日历的 60 日窗口。"""
    daily_data = SimpleNamespace(get_market_data_ex=partial(read_daily_frames, xtdata))

    def fwd60(code: str, day: _dt.date) -> float | None:
        symbol = _return_symbol(code)
        if not symbol:
            return None
        return symbol_fwd_window(daily_data, symbol, day, horizons=(60,), as_of=as_of)["fwd60"]

    return fwd60


def _pool_entries_with_history(
    st: Any, *, layer: str | None, as_of: _dt.date
) -> list[dict[str, Any]]:
    """当前段 + 已归档历史段，按报告日封顶（入池日不晚于报告日）。

    再入池后主表只剩最新一段，更早的入池样本和价格止损样本在历史段表里；验证只读主表
    会让它们消失。``superseded`` 段是连续在池中被改写入池时点产生的，不另计样本，
    与 LT 同口径过滤。
    """
    from my_trader_pkg.intel.store_pool_segments import EXIT_SUPERSEDED

    rows = list(st.mt_pool_entries(layer=layer, active_only=False))
    # 测试里的轻量替身 store 没有历史段表；真实 IntelStore 恒有该方法。
    segments = getattr(st, "mt_pool_entry_segments", None)
    if segments is not None:
        rows.extend(e for e in segments(layer=layer) if e.get("exit_reason") != EXIT_SUPERSEDED)
    day = as_of.isoformat()
    return [e for e in rows if str(e.get("entered_at") or "")[:10] <= day]


_EXIT_PEAK_LOOKBACK_DAYS = 370  # 退出前一年内的有效高点（52 周口径）


def _pre_exit_peak(xtdata: Any, symbol: str, exit_day: _dt.date) -> float | None:
    """退出日（含）前一年内的最高有效收盘价，作为「创新高」的比较价。

    取数失败、无行情或没有有效收盘价一律返回 None，调用方据此把样本排出分母，
    不拿退出后的 T+1 价格冒充基准。
    """
    start = (exit_day - _dt.timedelta(days=_EXIT_PEAK_LOOKBACK_DAYS)).strftime("%Y%m%d")
    data: Any = None
    try:
        data = xtdata.get_market_data_ex(
            [],
            [symbol],
            period="1d",
            start_time=start,
            end_time=exit_day.strftime("%Y%m%d"),
            fill_data=False,
        )
    except Exception as exc:
        logger.debug("mt_validate 退出前高点取数异常 (按缺失): %s %r", symbol, exc)
    # 取数异常时 data 仍是 None ⇒ frame 为空 ⇒ 该样本排出分母，不拿 T+1 价冒充基准。
    frame = (data or {}).get(symbol)
    if frame is None or len(frame) == 0:
        return None
    closes: list[float] = []
    for row in frame.itertuples():
        close = float(getattr(row, "close", 0) or 0)
        if math.isfinite(close) and close > 0:
            closes.append(close)
    return max(closes) if closes else None


def _default_returns_fn(
    xtdata: Any, *, as_of: _dt.date | None = None
) -> Callable[[str, _dt.date], dict[str, Any]]:
    """前向收益默认装载 (cohort.fwd_returns 1/5 日 + 20/60/120/250 交易日
    T+1 开盘→收盘口径 + 60 日新高代理). 取数异常按数据缺失 (不炸批)."""
    from my_trader_pkg.intel.cohort import fwd_returns

    anchor = business_day(as_of)
    cutoff = anchor.strftime("%Y%m%d")

    def get_bounded_market_data(*args: Any, **kwargs: Any) -> Any:
        # 共享收益计算继续复用 cohort；只在其数据端口限制报告的可见业务日。
        requested_end = str(kwargs.get("end_time") or cutoff)
        kwargs["end_time"] = min(requested_end, cutoff)
        return read_daily_frames(xtdata, *args, **kwargs)

    bounded_xtdata = SimpleNamespace(get_market_data_ex=get_bounded_market_data)

    def fn(code: str, biz_date: _dt.date) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if biz_date >= anchor:
            return out
        f1, f5 = fwd_returns(bounded_xtdata, biz_date, code)
        out["fwd1"], out["fwd5"] = f1, f5
        sym = _return_symbol(code)
        if not sym:
            return out
        try:
            start = (biz_date + _dt.timedelta(days=1)).strftime("%Y%m%d")
            end = (biz_date + _dt.timedelta(days=365 * 2 + 10)).strftime("%Y%m%d")
            # 同 lt 侧消歧: 下游 read_daily_frames 已默认 False + 硬闸, 此处显式声明
            # —— 填充柱会以平价假 bar 满足「开盘 >0」与期限成熟 (根数) 判据。
            data = bounded_xtdata.get_market_data_ex(
                [], [sym], period="1d", start_time=start, end_time=end, fill_data=False
            )
        except Exception as e:
            logger.debug("mt_validate 前向取数异常 (按缺失): %s %r", code, e)
            return out
        df = (data or {}).get(sym)
        if df is None or len(df) == 0:
            return out
        bars = [r for r in df.itertuples() if getattr(r, "Index", None) is not None]
        if not bars:
            return out
        op = float(getattr(bars[0], "open", 0) or 0)
        # T+1 锚点 open 必须有限 (cohort.symbol_fwd_window R2-B6/POOL-P2-05 同口径):
        # 停牌/缺口填充的 NaN open 能通过 op <= 0 (NaN 与任何值比较恒 False),
        # 随后 c/op 产出 NaN 前向收益 → 分层均值 NaN → atomic_write_json(allow_nan=False)
        # 在报告落盘处炸掉整周批 (AUD-20261207-mt-pool-audit/MT-01)。脏数据按诚实缺段处理。
        if not math.isfinite(op) or op <= 0:
            return out
        for key, h in _HORIZONS:
            if key in ("fwd1",) or key not in _FWD_KEYS:
                continue
            if len(bars) >= h:
                c = float(getattr(bars[h - 1], "close", 0) or 0)
                if math.isfinite(c) and c > 0:
                    out[key] = round(c / op - 1.0, 6)
        if len(bars) >= 60:
            closes = [float(getattr(b, "close", 0) or 0) for b in bars[:60]]
            peak = _pre_exit_peak(bounded_xtdata, sym, biz_date)
            if peak is not None and all(math.isfinite(c) and c > 0 for c in closes):
                # 创新高 = 后 60 日突破退出前有效高点；缺基准或后窗有脏价不判，样本不入分母。
                out["fwd60_new_high"] = bool(max(closes) > peak)
        return out

    return fn


_mean = mean  # C-04 兼容别名: ms/validate.py 旧 import 路径, B2 批迁移后退役


_spearman = spearman  # C-05 收敛 (2026-09-13): 权威 = intel.stats_common.spearman, 内部消费点不迁移


def _random_baseline(
    events: list[tuple[_dt.date, str]],
    universe_fn: Callable[[_dt.date], list[str]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
) -> dict[str, Any]:
    """同日同规模随机基线；保留本泳道的期限、固定种子及均值清洗规则。"""
    return random_baseline(
        events, universe_fn, returns_fn, keys=_FWD_KEYS, seed=_BASELINE_SEED, aggregate=_mean
    )


def run_mt_validate(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    xtdata: Any = None,
    returns_fn: Callable[[str, _dt.date], dict[str, Any]] | None = None,
    universe_fn: Callable[[_dt.date], list[str]] | None = None,
) -> dict[str, Any]:
    """mt_validate 周批 (SPEC §10.1): 分层 cohort + 翻倍兑现率 + 信号命中率 +
    五维 IC + 随机基线 + 回撤治理, 样本不足 insufficient_sample 诚实标记.

    returns_fn(code, biz_date) -> {fwd1/fwd20/fwd60/fwd120/fwd250/...}
    (测试注入点); universe_fn(biz_date) -> [code] 可投域 (随机基线用).
    返回 {ok, degraded, message, stats} 与既有批同形态.
    """
    from my_trader_pkg.intel.mt.market_gate import record_market_gate
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    sdk_state: str | None = None
    try:
        if xtdata is None and returns_fn is None:
            # xtquant is an optional runtime dependency.  The validation batch
            # also supports injected returns (used by offline/replay runs), so
            # do not make those callers import the SDK just to construct a
            # report.  A live run without the SDK is a degraded, empty-data
            # batch: 缺失/损坏是独立分态, 不炸批, 也不得混报成样本不足。
            xtdata, sdk_state = optional_market_sdk()
        if returns_fn is not None:
            rfn = returns_fn
        elif xtdata is None:
            rfn = lambda _code, _day: {}
        else:
            rfn = _default_returns_fn(xtdata, as_of=biz_date)
        ufn = universe_fn or (
            lambda d: [str(r["code"]) for r in st.universe_rows(d) if r.get("in_investable")]
        )
        min_events = int(cfg.cohort_min_events)

        # ---- 分层 cohort (§10.1): admitted vs rejected 前向收益 ----
        layers: list[dict[str, Any]] = []
        excluded_backfill_layers = 0
        for layer in _MT_LAYERS:
            admitted: list[tuple[_dt.date, str]] = []
            rejected: list[tuple[_dt.date, str]] = []
            # 同日同码只算一个事件样本 (去重 + admitted 优先口径单一权威 =
            # cohort.admission_events; 2026-09-11 收敛, 本处原为同缺陷第三份实现,
            # 分母被存量重复行 (mt mid 实测 997 行) 与同日重跑灌水)。
            backfill_events = _backfill_marked_events(st, layer)
            layer_backfill = 0
            for event, decision in admission_events(st, pool_layer=layer, until=biz_date).items():
                if event in backfill_events:
                    # 历史回补是修复/研究语义，不是实时观测 (pool_contract C1-a 第 4 条)。
                    layer_backfill += 1
                    continue
                (admitted if decision == "admitted" else rejected).append(event)
            excluded_backfill_layers += layer_backfill
            stat: dict[str, Any] = {
                "pool_layer": layer,
                "n_admitted": len(admitted),
                "n_rejected": len(rejected),
                "excluded_backfill": layer_backfill,
                "conclusion": "insufficient_sample",
            }
            if len(admitted) < min_events or len(rejected) < min_events:
                stat["reason"] = (
                    f"事件数不足 (admitted {len(admitted)} / rejected {len(rejected)} "
                    f"< {min_events}), 不结论"
                )
                stat["baseline"] = _random_baseline(admitted, ufn, rfn) if admitted else None
                layers.append(stat)
                continue
            per_h: dict[str, list[float]] = {k: [] for k in _FWD_KEYS}
            for d, code in sorted(admitted):
                for k, v in rfn(code, d).items():
                    if k in _FWD_KEYS and v is not None:
                        per_h[k].append(float(v))
            for k in _FWD_KEYS:
                stat[f"admitted_{k}"] = _mean(per_h[k])
            per_h_r: dict[str, list[float]] = {k: [] for k in _FWD_KEYS}
            for d, code in sorted(rejected):
                for k, v in rfn(code, d).items():
                    if k in _FWD_KEYS and v is not None:
                        per_h_r[k].append(float(v))
            for k in _FWD_KEYS:
                stat[f"rejected_{k}"] = _mean(per_h_r[k])
            if stat["admitted_fwd1"] is not None and stat["rejected_fwd1"] is not None:
                if stat["admitted_fwd1"] > 0:
                    stat["kill_ratio"] = round(stat["rejected_fwd1"] / stat["admitted_fwd1"], 4)
                else:
                    stat["kill_ratio"] = None
            stat["baseline"] = _random_baseline(admitted, ufn, rfn)
            stat["n_evaluable"] = {
                k: {"admitted": len(per_h[k]), "rejected": len(per_h_r[k])} for k in _FWD_KEYS
            }
            if any(
                len(per_h[k]) >= min_events and len(per_h_r[k]) >= min_events for k in _FWD_KEYS
            ):
                stat["conclusion"] = "ok"
            else:
                stat["reason"] = "各期限可评估收益样本均不足，不结论"
            layers.append(stat)

        # ---- 翻倍兑现率 (§10.1): 入池满 12 个月样本 ≥10 才出结论 ----
        # 回补样本先剔除再统计 (pool_contract C1-a 第 4 条)：历史回补件是修复/
        # 研究语义，不计入兑现率/晋级统计；剔除数在报告与 stats 显式披露。
        pool_entries: list[dict[str, Any]] = []
        for layer in ("watch", "core"):
            pool_entries.extend(_pool_entries_with_history(st, layer=layer, as_of=biz_date))
        pool_entries, excluded_backfill_doubling = _split_backfill_rows(pool_entries)
        # 历史覆盖锚点 = 非回补池条目的最早入池日；无条目时退回最早评分日。
        history_anchor: _dt.date | None = None
        for e in pool_entries:
            try:
                entered_anchor = _dt.date.fromisoformat(str(e.get("entered_at") or "")[:10])
            except ValueError:
                # 非静默吞异常(棘轮 code_debt_silent_swallow): 脏入池日跳过但留痕
                logger.debug("入池条目 entered_at 不可解析, 跳过锚点: %r", e.get("entered_at"))
                continue
            if entered_anchor > biz_date:
                continue
            if history_anchor is None or entered_anchor < history_anchor:
                history_anchor = entered_anchor
        if history_anchor is None:
            score_days = [d for d in st.mt_score_dates(limit=24, before=biz_date) if d <= biz_date]
            if score_days:
                history_anchor = min(score_days)
        covered_months = _months_elapsed(history_anchor, biz_date)
        double_ret: list[float] = []
        for e in pool_entries:
            entered_s = str(e.get("entered_at") or "")[:10]
            try:
                entered = _dt.date.fromisoformat(entered_s)
            except ValueError:
                logger.debug("入池条目 entered_at 不可解析, 跳过: %r", e.get("entered_at"))
                continue
            if biz_date - entered < _dt.timedelta(days=365):
                continue
            v = rfn(str(e["code"]), entered).get("fwd250")
            if v is not None:
                double_ret.append(float(v))
        doubling: dict[str, Any] = {
            "n": len(double_ret),
            "conclusion": "insufficient_sample",
            "excluded_backfill": excluded_backfill_doubling,
            "covered_months": covered_months,
            "required_months": _DOUBLE_REQUIRED_MONTHS,
            "history_anchor": history_anchor.isoformat() if history_anchor is not None else "",
        }
        if len(double_ret) < _DOUBLE_MIN_SAMPLES:
            if covered_months < _DOUBLE_REQUIRED_MONTHS:
                # 历史不足是独立分态，不得用笼统 insufficient_sample 掩盖真实原因。
                doubling["reason"] = "history_short"
                doubling["reason_detail"] = (
                    f"历史覆盖 {covered_months}/{_DOUBLE_REQUIRED_MONTHS} 月, "
                    f"满 12 月样本 {len(double_ret)} < {_DOUBLE_MIN_SAMPLES}, 不结论"
                )
            else:
                doubling["reason"] = (
                    f"满 12 月样本 {len(double_ret)} < {_DOUBLE_MIN_SAMPLES}, 不结论"
                )
        else:
            doubling["double_rate"] = round(
                sum(1 for v in double_ret if v >= 1.0) / len(double_ret), 4
            )
            doubling["conclusion"] = "ok"

        # ---- 信号命中率 (§10.1): 每类信号前向 60 交易日平均超额 ----
        # 只统计 mt 自有信号枚举 (§7.2): mt_signals 是 mt/ms 共用表 (store.py
        # DDL 注记 —— ms 复用同表扩展 signal_type), 按「表内实际出现的类型」
        # 遍历会把 ms 泳道信号 (auction_strength 等) 混进中线标定报告。
        # 同款泳道过滤见 ms/validate.py; PIT 过滤 (信号日 ≤ 复核业务日) 同款。
        signal_fwd60: Callable[[str, _dt.date], float | None]
        if returns_fn is not None or xtdata is None:
            # 注入的 fwd60 由调用方提供，保留离线及回放入口。
            def injected_signal_fwd60(code: str, day: _dt.date) -> float | None:
                value = rfn(code, day).get("fwd60")
                return float(value) if value is not None else None

            signal_fwd60 = injected_signal_fwd60
        else:
            signal_fwd60 = _signal_fwd60_fn(xtdata, as_of=biz_date)

        benchmark_by_day: dict[_dt.date, float | None] = {}
        signal_stats: list[dict[str, Any]] = []
        excluded_backfill_signals = 0
        for stype in SIGNAL_TYPES:
            rows = [
                r
                for r in st.mt_signals_rows(signal_type=stype)
                if str(r["biz_date"])[:10] <= biz_date.isoformat()
            ]
            rows, excluded_signal = _split_backfill_rows(rows)
            excluded_backfill_signals += excluded_signal
            stat_s: dict[str, Any] = {
                "signal_type": stype,
                "n": len(rows),
                "excluded_backfill": excluded_signal,
                "conclusion": "insufficient_sample",
            }
            if len(rows) < _SIGNAL_MIN_SAMPLES:
                stat_s["reason"] = f"信号次数 {len(rows)} < {_SIGNAL_MIN_SAMPLES}, 不结论"
                signal_stats.append(stat_s)
                continue
            fwds: list[float] = []
            excess: list[float] = []
            for r in rows:
                try:
                    d = _dt.date.fromisoformat(str(r["biz_date"]))
                except ValueError:
                    logger.debug("信号行 biz_date 不可解析, 跳过: %r", r["biz_date"])
                    continue
                stock_return = signal_fwd60(str(r["code"]), d)
                if stock_return is None or not math.isfinite(stock_return):
                    continue
                fwds.append(stock_return)
                if d not in benchmark_by_day:
                    benchmark_by_day[d] = signal_fwd60(_BENCH_INDEX_SYM, d)
                benchmark_return = benchmark_by_day[d]
                if benchmark_return is not None and math.isfinite(benchmark_return):
                    difference = stock_return - benchmark_return
                    if math.isfinite(difference):
                        excess.append(difference)
            stat_s["n_evaluable"] = len(fwds)
            stat_s["n_excess_evaluable"] = len(excess)
            if len(fwds) >= _SIGNAL_MIN_SAMPLES:
                stat_s["fwd60_mean"] = _mean(fwds)
            if len(excess) >= _SIGNAL_MIN_SAMPLES:
                stat_s["fwd60_excess_mean"] = _mean(excess)
                stat_s["conclusion"] = "ok"
            else:
                stat_s["reason"] = f"有效超额配对 {len(excess)} < {_SIGNAL_MIN_SAMPLES}，不结论"
            signal_stats.append(stat_s)

        # ---- 五维 IC (§10.1): 月度重评各维分数与前向 1/3/6 月收益配对 ----
        ic_samples: list[tuple[str, _dt.date, dict[str, float | None]]] = []
        excluded_backfill_ic = 0
        for d in st.mt_score_dates(limit=24, before=biz_date):
            if d > biz_date:
                continue
            for row in st.mt_scores_rows(d):
                if _backfill_marker(row) is not None:
                    excluded_backfill_ic += 1
                    continue
                ic_samples.append((str(row["code"]), d, {k: row.get(k) for k in _IC_DIMS}))
        ic_out = dimension_ic(
            ic_samples, rfn, dims=_IC_DIMS, horizons=_IC_KEYS, min_pairs=_IC_MIN_SAMPLES
        )
        ic_out["excluded_backfill"] = excluded_backfill_ic
        # 保留历史报告的 60 日样本数及平铺维度键，完整期限另随报告返回。
        ic_out["n_evaluable_by_horizon"] = ic_out["n_evaluable"]
        ic_out["n_evaluable"] = ic_out["n_evaluable"]["fwd60"]
        if "dims" in ic_out:
            ic_out.update({dim: ic_out["dims"][dim]["ic_fwd60"] for dim in _IC_DIMS})

        # ---- 回撤治理 (§10.1): price_stop 误杀率 (触发后 60 日创新高占比) ----
        price_stop_rows = [
            e
            for e in _pool_entries_with_history(st, layer=None, as_of=biz_date)
            if e.get("exit_reason") == "price_stop" and e.get("exited_at")
        ]
        price_stop_rows, excluded_backfill_drawdown = _split_backfill_rows(price_stop_rows)
        drawdown: dict[str, Any] = {
            "n": len(price_stop_rows),
            "excluded_backfill": excluded_backfill_drawdown,
            "conclusion": "insufficient_sample",
        }
        # 只统计「可评估」样本 (exited_at 可解析 且 前向 60 日窗口已满 → fwd60_new_high
        # 非 None): 原分母含不可解析/前向缺失的行 → 误杀率被稀释偏低且门槛按原始数伪报 ok。
        # 修复 #4922 独立审计 R-mis_kill (§10.1 诚实标记)。
        new_high_n = 0
        n_eval = 0
        for e in price_stop_rows:
            try:
                d = _dt.date.fromisoformat(str(e["exited_at"])[:10])
            except ValueError:
                logger.debug("price_stop 行 exited_at 不可解析, 跳过: %r", e["exited_at"])
                continue
            nh = rfn(str(e["code"]), d).get("fwd60_new_high")
            if nh is None:
                continue
            n_eval += 1
            if nh is True:
                new_high_n += 1
        drawdown["n_evaluable"] = n_eval
        if n_eval < _EXIT_MIN_SAMPLES:
            drawdown["reason"] = f"可评估 price_stop 样本 {n_eval} < {_EXIT_MIN_SAMPLES}, 不结论"
        else:
            drawdown["mis_kill_rate"] = round(new_high_n / n_eval, 4)
            drawdown["conclusion"] = "ok"

        # ---- 大盘方向闸记录 (§9.3): 只记录标定, 不做仓位控制 ----
        market_gate = record_market_gate(cfg, biz_date)
        market_gate_report = {
            "path": str(market_gate["path"]),
            "state": market_gate["state"],
            # 本轮是否沿用同日既有记录、以及沿用的原因 (MT-07: 失败形态不覆盖结论)
            "kept_existing": bool(market_gate.get("kept_existing")),
            "kept_reason": str(market_gate.get("kept_reason") or ""),
        }

        degraded = bool(layers) and all(l["conclusion"] == "insufficient_sample" for l in layers)
        if sdk_state is not None:
            # SDK 不可用 = 未取数降级, 与「样本不足」是两个分态 (LM-V2-P3-02)
            degraded = True
        state = validation_state(sdk_state=sdk_state, degraded=degraded)
        report = {
            "date": biz_date.isoformat(),
            "min_events": min_events,
            "data_state": state,
            "sdk_state": sdk_state,
            "layers": layers,
            "doubling_rate": doubling,
            "signal_hit_rate": signal_stats,
            "ic_5dim": ic_out,
            "drawdown_governance": drawdown,
            "market_gate": market_gate_report,
            "payload_hash": payload_hash([layers, doubling, signal_stats, ic_out, drawdown]),
        }
        vdir = cfg.mt_dir / "validation"
        vdir.mkdir(parents=True, exist_ok=True)
        path = vdir / f"mt_validate_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(path, report)
        excluded_backfill_total = (
            excluded_backfill_layers
            + excluded_backfill_doubling
            + excluded_backfill_signals
            + excluded_backfill_ic
            + excluded_backfill_drawdown
        )
        doubling_reason = str(doubling.get("reason") or "")
        doubling_state = str(doubling["conclusion"])
        if doubling_reason == "history_short":
            doubling_state = (
                f"{doubling['conclusion']} (history_short: 历史覆盖 "
                f"{doubling['covered_months']}/{doubling['required_months']} 月)"
            )
        sdk_note = (
            "可选行情 SDK 不可用 (xtquant 缺失或导入损坏): 前向收益按未取数降级, 与样本不足分态; "
            if sdk_state is not None
            else ""
        )
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"mt_validate 完成{sdk_note}: 分层 cohort 3 层 / 翻倍兑现率 / 信号命中率 / "
                f"五维 IC / 随机基线 / 回撤治理 + 大盘闸记录 → {path} "
                f"(样本不足层已 insufficient_sample 诚实标记; 兑现率 {doubling_state}; "
                f"历史回补已剔除 {excluded_backfill_total} 条)"
            ),
            "stats": {
                "path": str(path),
                "data_state": state,
                "sdk_state": sdk_state,
                "source_health": sdk_heartbeat_health(sdk_state) if sdk_state else [],
                "layers": {l["pool_layer"]: l["conclusion"] for l in layers},
                "doubling_rate": doubling["conclusion"],
                "doubling_rate_reason": doubling_reason,
                "doubling_covered_months": doubling["covered_months"],
                "doubling_required_months": doubling["required_months"],
                "excluded_backfill": excluded_backfill_total,
                "signal_hit_rate": [s["conclusion"] for s in signal_stats],
                "ic_5dim": ic_out["conclusion"],
                "drawdown_governance": drawdown["conclusion"],
                "market_gate_path": str(market_gate["path"]),
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["run_mt_validate"]
