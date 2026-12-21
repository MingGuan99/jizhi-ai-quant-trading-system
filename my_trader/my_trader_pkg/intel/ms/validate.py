"""中短线池验证周批 (SPEC 20260909 §10.1): 分层 cohort / 60 日翻倍兑现率
(描述性) / 信号命中率 / 随机基线 + 三项核心补缺 (2026-09-10): 情绪闸规避 A 杀 /
路径分型错配代价 / 回撤治理.

全部指标复用 cohort 骨架 (fwd_returns) 并扩展中短线口径 (fwd10/20/40/60 交易日
close 口径); 样本不足一律 insufficient_sample 诚实标记 (不产出结论, 不占位数字);
随机基线同可投域随机抽同规模, 种子固定 (20260909) 保证可重算. 产物
ms_dir/validation/ms_validate_YYYYMMDD.json (含 payload_hash 幂等哈希).

诚实标记 (§10.1): 中短线样本积累快于 mt/lt (日频候选), 但翻倍兑现率与右尾厚度
前 3 个月 insufficient_sample 属正常; 翻倍兑现率是描述性右尾统计, 不是优化目标.
"""

from __future__ import annotations

import datetime as _dt
import logging
import random
from functools import cache, lru_cache
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ

# 准入事件聚合 (同日同码去重 + admitted 优先) 单一权威 = cohort.admission_events;
# 本模块只转发, 不再自带第二份实现 (2026-09-11 收敛, authority_sources 禁双实现)。
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.cohort import admission_events

# cohort 骨架件 (2026-09-16 大文件棘轮 python_large_files 清偿, 正文 =
# ms.validate_assembly): 前向口径 `_HORIZONS` / 基线种子 `_BASELINE_SEED` /
# `_FWD_KEYS` 与 `_forward_window_mature` / `_random_baseline` 纯搬运至
# validate_assembly (判据与常量仍各只有一份, 非双实现); `_admission_events` 仍留宿主
# (测试以 ms.validate.admission_events 为 patch 目标)。宿主保留同名再导出 —— 既有
# `ms_validate._forward_window_mature` 调用面与 patch 目标不变 (同 validate_metrics
# 先例, F401 已全局豁免)。
from my_trader_pkg.intel.ms.validate_assembly import (
    _BASELINE_SEED,
    _FWD_KEYS,
    _HORIZONS,
    _forward_window_mature,
    _random_baseline,
)

# 1d 收盘装载单一权威 = ms.exits (线闸同一装载器: 裸码转带后缀 + lt.factors
# load_price_series + 同一条降级路径); 「收回」读数与线闸触发同源取数, 不另立
from my_trader_pkg.intel.ms.exits import _default_price_loader
from my_trader_pkg.intel.ms.pools import payload_hash

# 读数装配件 (采样 / PIT 序列对齐) 单一权威 = ms.validate_assembly (2026-09-12 拆分:
# 宿主超大文件棘轮阈值 1000 行, 且采样循环原为两份副本 —— 拆出即收敛为一份);
# 本模块 re-export 供既有消费方 (测试) 按 ms.validate.<name> 取用, 非第二实现。
from my_trader_pkg.intel.ms.validate_assembly import (
    _break_ma_recoveries,
    _exit_re_limit_samples,
    _sampled_baseline_returns,
)

# 指标纯函数单一权威 = ms.validate_metrics (2026-09-10 拆分); 本模块 re-export
# 供既有消费方 (测试/报告) 按 ms.validate.<metric> 取用, 非第二实现。
from my_trader_pkg.intel.ms.validate_metrics import (
    RETURNS_CACHE_SIZE,
    _A_KILL_THRESHOLD,
    _BASELINE_MAX_PER_DAY,
    _BREAK_MA_MA_N,
    _a_kill_rate,
    _auction_full_start,
    _bh_fdr,
    _iso_day,
    _max_drawdown,
    _number,
    _read_env_stage,
    _spearman,
    board_odds_sensitivity,
    drawdown_governance,
    env_stage_avoidance,
    exit_gate_quality,
    expected_excess_vs_baseline,
    path_mismatch_cost,
    payoff_realization,
    promotion_hit_rate,
    right_tail_vs_baseline,
    soft_factor_ic,
)
from my_trader_pkg.intel.ms.validate_signals import signal_hit_rate
from my_trader_pkg.intel.stats_common import mean
from my_trader_pkg.intel.st.validate import FetchLedger, fetch_failure_result  # MS-N09 取数证据

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.ms.validate")

# 分层统计覆盖的池层 (SPEC §10.1: ms.scan/watch/core 各层)
_MS_LAYERS = ("ms_scan", "ms_watch", "ms_core")


# 翻倍兑现率样本门槛 (§10.1: 满 60 日样本 ≥20 才出描述结论)
_DOUBLE_MIN_SAMPLES = 20
# 情绪闸规避 A 杀样本门槛 (§10.1: 每档 ≥20 个交易日)
# A 杀阈值 (§10.1): 前向 20 交易日收益 ≤ −20% 计一次 A 杀遭遇
# 路径分型错配样本门槛 (§10.1: ≥100 个判型样本)
# 错配① 判 board_leader、5 日无晋级, 但 ex-post fwd20 ≥ +15% (板闸次日会砍掉)
# 回撤治理样本门槛 (§10.1: 全仿真期; 代理口径下至少 20 个有效交易日才出结论)
# 随机基线单日抽样上限 (只/日): 防全市场遍历, 与 cohort 基线同种子同规模口径


def _admission_events(
    st: Any, *, pool_layer: str, until: _dt.date
) -> dict[tuple[_dt.date, str], str]:
    """``pool_admission_log`` → {(日, 码): 决策}; 转发 cohort.admission_events.

    去重与「admitted 优先」口径的正文与理由 (跨引擎晚批覆盖早批、同日重跑灌水、
    存量重复行) 见 :func:`my_trader_pkg.intel.cohort.admission_events` ——
    2026-09-11 收敛为单一实现 (cohort/ms/mt 三处同语义去重曾各写一份, 本模块
    此前自带的那份即 #5019/#5032 教训来源), 本函数只转发, 不再复制实现.
    """
    return admission_events(st, pool_layer=pool_layer, until=until)


def _bar_day(value: Any) -> _dt.date | None:
    text = str(value)
    try:
        return (
            _dt.datetime.strptime(text[:8], "%Y%m%d").replace(tzinfo=CN_TZ).date()
            if text[:8].isdigit()
            else _dt.date.fromisoformat(text[:10])
        )
    except ValueError:
        return None


class _AsOfData:
    """给 cohort 同源收益口径提供已裁去未来和重复日期的行情视图。"""

    def __init__(self, xtdata: Any, as_of: _dt.date):
        self.xtdata = xtdata
        self.as_of = as_of

    def get_market_data_ex(self, *args: Any, **kwargs: Any) -> Any:
        kwargs["end_time"] = min(
            str(kwargs.get("end_time") or "99991231"), self.as_of.strftime("%Y%m%d")
        )
        start = _bar_day(kwargs.get("start_time"))
        data = read_daily_frames(self.xtdata, *args, **kwargs)
        result = {}
        for code, df in (data or {}).items():
            if df is None:
                continue
            days = [_bar_day(index) for index in df.index]
            selected = [
                i
                for i, d in enumerate(days)
                if d is not None and (start is None or d >= start) and d <= self.as_of
            ]
            frame = df.iloc[selected].copy()
            frame.index = [days[i] for i in selected]
            result[code] = frame.loc[~frame.index.duplicated(keep="last")].sort_index()
        return result


def _default_returns_fn(
    xtdata: Any, *, as_of: _dt.date | None = None
) -> Callable[[str, _dt.date], dict[str, Any]]:
    """前向收益默认装载 (fwd1/5 复用 cohort.fwd_returns + fwd10/20/40/60 T+1
    开盘→收盘口径). 取数异常按数据缺失 (不炸批)."""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.cohort import fwd_returns

    if not isinstance(xtdata, FetchLedger):  # run_ms_validate 已装「计数 → as-of 视图」两层
        xtdata = _AsOfData(xtdata, as_of or now_cn().date())

    def fn(code: str, biz_date: _dt.date) -> dict[str, Any]:
        out: dict[str, Any] = {}
        f1, f5 = fwd_returns(xtdata, biz_date, code)
        out["fwd1"] = f1
        out["fwd5"] = f5
        try:
            sym = route_plain_to_xt_symbol(code)
        except Exception:
            return out
        if not sym:
            return out
        try:
            start = (biz_date + _dt.timedelta(days=1)).strftime("%Y%m%d")
            end = (biz_date + _dt.timedelta(days=130)).strftime("%Y%m%d")
            data = read_daily_frames(xtdata, [], [sym], period="1d", start_time=start, end_time=end)
        except Exception as e:
            logger.debug("ms_validate 前向取数异常 (按缺失): %s %r", code, e)
            return out
        df = (data or {}).get(sym)
        if df is None or len(df) == 0:
            return out
        bars = [r for r in df.itertuples() if getattr(r, "Index", None) is not None]
        if not bars:
            return out
        op = _number(getattr(bars[0], "open", None))
        if op is None or op <= 0:
            return out
        for key, h in _HORIZONS:
            if key in ("fwd1", "fwd5"):
                continue
            if len(bars) >= h:
                c = _number(getattr(bars[h - 1], "close", None))
                if c is not None and c > 0:
                    out[key] = round(c / op - 1.0, 6)
        if len(bars) >= 60:
            closes = [_number(getattr(b, "close", None)) for b in bars[:60]]
            if all(c is not None and c > 0 for c in closes):
                valid = [c for c in closes if c is not None]
                out["max60"] = max(valid) / op - 1.0
                # 实际最大下行 (§10.1 盈亏比兑现度分母, 2026-09-11 审计 D1):
                # 与 max60 对称取窗内最低收盘; 旧实现下行取 fwd1 单日收益, 结构性
                # 偏小 → realized_ratio 虚高, 把「兑现度」度量成假读数.
                out["min60"] = min(valid) / op - 1.0
        return out

    return fn


def run_ms_validate(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    xtdata: Any = None,
    returns_fn: Callable[[str, _dt.date], dict[str, Any]] | None = None,
    universe_fn: Callable[[_dt.date], list[str]] | None = None,
    price_loader: Callable[..., dict[str, list[float]]] | None = None,
) -> dict[str, Any]:
    """ms_validate 周批 (SPEC §10.1): 分层 cohort + 翻倍兑现率 + 信号命中率 +
    随机基线, 样本不足 insufficient_sample 诚实标记.

    returns_fn(code, biz_date) -> {fwd1/fwd10/fwd20/fwd40/fwd60/...}
    (测试注入点); universe_fn(biz_date) -> [code] 可投域 (随机基线用);
    price_loader(codes, as_of, *, lookback_days=None) -> {code: [close...]}
    1d 收盘序列 (线闸误杀「10 日收回」用; 缺省 ``ms.exits._default_price_loader``
    —— 与线闸同一装载权威, 不另立取数路径).
    返回 {ok, degraded, message, stats} 与既有批同形态.
    """
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        if xtdata is None and returns_fn is None:
            from xtquant import xtdata as _xt

            xtdata = _xt
        # MS-N09: 计数装在 as-of 视图之上 (= cohort/日线读取看到的逐次取数结果)
        ledger = FetchLedger(_AsOfData(xtdata, biz_date))
        raw_returns = returns_fn or _default_returns_fn(ledger, as_of=biz_date)

        @cache
        def mature_days(d: _dt.date) -> int:
            from my_trader_pkg.market.trading_session import is_trading_day_strict

            count = 0
            current = d
            while current < biz_date and count < 60:
                current += _dt.timedelta(days=1)
                count += int(is_trading_day_strict(_dt.datetime.combine(current, _dt.time(12))))
            return count

        @lru_cache(maxsize=RETURNS_CACHE_SIZE)
        def rfn(code: str, d: _dt.date) -> dict[str, Any]:
            if d >= biz_date:
                return {}
            try:
                values = raw_returns(code, d)
            except Exception as exc:
                logger.warning("ms_validate 收益缺失 code=%s date=%s: %r", code, d, exc)
                return {}
            values_obj: object = values
            if not isinstance(values_obj, dict):
                return {}
            values = values_obj
            mature = mature_days(d)
            return {
                k: value
                for k, horizon in (*_HORIZONS, ("max60", 60), ("min60", 60))
                if mature >= horizon and (value := _number(values.get(k))) is not None
            }

        ufn = universe_fn or (
            lambda d: [str(r["code"]) for r in st.universe_rows(d) if r.get("in_investable")]
        )
        min_events = int(cfg.cohort_min_events)

        # ---- 分层 cohort (§10.1): admitted vs rejected 前向收益 ----
        layers: list[dict[str, Any]] = []
        for layer in _MS_LAYERS:
            admitted: list[tuple[_dt.date, str]] = []
            rejected: list[tuple[_dt.date, str]] = []
            # 同日同码只算一个事件样本 (跨引擎/重跑口径见 _admission_events)。
            events = _admission_events(st, pool_layer=layer, until=biz_date)
            for event, decision in events.items():
                (admitted if decision == "admitted" else rejected).append(event)
            stat: dict[str, Any] = {
                "pool_layer": layer,
                "n_admitted": len(admitted),
                "n_rejected": len(rejected),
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
                stat[f"admitted_{k}"] = mean(per_h[k])
            per_h_r: dict[str, list[float]] = {k: [] for k in _FWD_KEYS}
            for d, code in sorted(rejected):
                for k, v in rfn(code, d).items():
                    if k in _FWD_KEYS and v is not None:
                        per_h_r[k].append(float(v))
            for k in _FWD_KEYS:
                stat[f"rejected_{k}"] = mean(per_h_r[k])
            if stat["admitted_fwd1"] is not None and stat["rejected_fwd1"] is not None:
                stat["kill_ratio"] = (
                    round(stat["rejected_fwd1"] / stat["admitted_fwd1"], 4)
                    if stat["admitted_fwd1"] > 0
                    else None
                )
            stat["baseline"] = _random_baseline(admitted, ufn, rfn)
            stat["mature_samples"] = {
                k: {"admitted": len(per_h[k]), "rejected": len(per_h_r[k])} for k in _FWD_KEYS
            }
            stat["conclusion"] = (
                "ok"
                if all(
                    len(per_h[k]) >= min_events and len(per_h_r[k]) >= min_events for k in _FWD_KEYS
                )
                else "insufficient_sample"
            )
            layers.append(stat)

        # ---- 60 日翻倍兑现率 (§10.1, 描述性): 入池满 60 交易日样本 ≥20 ----
        # 分路径统计 (§10.1 原文「分路径统计」, 2026-09-12 补缺): 分型取条目
        # path_type (与盈亏比兑现度/错配代价同一字段, 不另立口径); 每路径套用
        # 同一 ≥20 描述门槛, 路径样本不足该项留 insufficient_sample。
        double_ret: list[float] = []
        double_seen: set[tuple[str, _dt.date]] = set()
        double_by_path: dict[str, list[float]] = {}
        for layer in ("watch", "core"):
            for e in st.ms_pool_entries(layer=layer, active_only=False):
                entered_s = str(e.get("entered_at") or "")[:10]
                try:
                    entered = _dt.date.fromisoformat(entered_s)
                except ValueError:
                    logger.debug("入池条目 entered_at 不可解析, 跳过: %r", e.get("entered_at"))
                    continue
                double_event = str(e["code"]), entered
                if double_event in double_seen or entered >= biz_date:
                    continue
                double_seen.add(double_event)
                v = rfn(str(e["code"]), entered).get("max60")
                if v is not None:
                    double_ret.append(float(v))
                    double_by_path.setdefault(
                        str(e.get("path_type") or "") or "unknown", []
                    ).append(float(v))
        doubling: dict[str, Any] = {"n": len(double_ret), "conclusion": "insufficient_sample"}
        if len(double_ret) < _DOUBLE_MIN_SAMPLES:
            doubling["reason"] = f"满 60 日样本 {len(double_ret)} < {_DOUBLE_MIN_SAMPLES}, 不结论"
        else:
            doubling["double_rate"] = round(
                sum(1 for v in double_ret if v >= 1.0) / len(double_ret), 4
            )
            doubling["conclusion"] = "ok"
        doubling["by_path"] = {
            path: {
                "n": len(values),
                "double_rate": (
                    round(sum(1 for v in values if v >= 1.0) / len(values), 4)
                    if len(values) >= _DOUBLE_MIN_SAMPLES
                    else None
                ),
                "conclusion": (
                    "ok" if len(values) >= _DOUBLE_MIN_SAMPLES else "insufficient_sample"
                ),
            }
            for path, values in sorted(double_by_path.items())
        }

        # ---- 信号命中率 (§10.1): 弱转强/晋级/共振前向 20 日平均超额 ----
        signal_stats = signal_hit_rate(
            st,
            biz_date,
            ufn=ufn,
            rfn=rfn,
            mature_days=mature_days,
            seed=_BASELINE_SEED,
        )

        # ---- §10.1 核心指标扩展 (2026-09-10 补缺): 期望超额 / 右尾厚度 /
        # 盈亏比兑现度 / 软因子 IC / 晋级命中率 / 三快闸质量 / PIT 边界 ----
        # 数据装配: ms_scan admitted 事件 + 随机基线样本 (分位数用)
        # 同日同码去重 (2026-09-11 审计 D2): log_admissions 是 append-only, 三引擎
        # 同日可各写一行、同日重跑重复留痕 —— 不去重会让样本门槛被运行次数顶过
        # (2 个真实候选重跑 15 次即凑满两侧 ≥30 得假 ok), 与上方 layers 块同口径
        # (含「admitted 优先」跨引擎裁决, 见 _admission_events).
        scan_events = _admission_events(st, pool_layer="ms_scan", until=biz_date)
        scan_admitted = sorted(k for k, v in scan_events.items() if v == "admitted")

        # 期望超额 / 右尾厚度**按层** (§10.1 原文「各层 admitted 前向 20/60 日平均
        # 超额收益」「admitted 前向 60 日收益 P90/P95/P99 vs 随机基线同分位」,
        # 2026-09-12 补缺): 旧装配只算 ms_scan 一层, watch/core 缺失 —— 事件源与
        # 上方分层 cohort 同源 (_admission_events) 且同为 admitted 侧, 不另立口径;
        # 每层基线为同日可投域随机抽 1 只 (抽样单一权威 = validate_assembly.
        # _sampled_baseline_returns, 与 _random_baseline 同一实现, 非两份副本)。
        rng = random.Random(_BASELINE_SEED)
        # 逐层各自一个同种子派生实例 (层序偏移): 层间抽样位置互不平移, 主实例只
        # 服务 ms_scan —— 既有 expected_excess/right_tail 读数与下游 (情绪闸基线 /
        # 回撤治理的 rng.sample) 的抽样位置逐位不变 (补缺只增读数, 不改既有读数).
        layer_rngs = {
            layer: (rng if i == 0 else random.Random(_BASELINE_SEED + i))
            for i, layer in enumerate(_MS_LAYERS)
        }
        expected_excess_by_layer: dict[str, Any] = {}
        right_tail_by_layer: dict[str, Any] = {}
        admitted_by_layer: dict[str, int] = {}
        matured_by_layer: dict[str, dict[str, int]] = {}
        for layer in _MS_LAYERS:
            layer_admitted = sorted(
                k
                for k, v in _admission_events(st, pool_layer=layer, until=biz_date).items()
                if v == "admitted"
            )
            admitted_by_layer[layer] = len(layer_admitted)
            layer_returns: dict[str, list[float]] = {"fwd20": [], "fwd60": []}
            for d, code in layer_admitted:
                for k in ("fwd20", "fwd60"):
                    value = rfn(code, d).get(k)
                    if value is not None:
                        layer_returns[k].append(float(value))
            matured_by_layer[layer] = {k: len(v) for k, v in layer_returns.items()}
            layer_baseline = _sampled_baseline_returns(
                layer_admitted,
                universe_fn=ufn,
                returns_fn=rfn,
                rng=layer_rngs[layer],
                keys=("fwd20", "fwd60"),
            )["samples"]
            expected_excess_by_layer[layer] = {
                "fwd20": expected_excess_vs_baseline(
                    layer_returns["fwd20"], layer_baseline["fwd20"]
                ),
                "fwd60": expected_excess_vs_baseline(
                    layer_returns["fwd60"], layer_baseline["fwd60"]
                ),
            }
            right_tail_by_layer[layer] = {
                "fwd60": right_tail_vs_baseline(layer_returns["fwd60"], layer_baseline["fwd60"])
            }
        # 顶层字段保 ms_scan 语义不变 (既有消费方/报告 schema 向后兼容), 分层读数
        # 走新增的 *_by_layer (同一份计算对象, 非第二实现), 三者同进报告与哈希
        expected_excess = expected_excess_by_layer[_MS_LAYERS[0]]
        right_tail = right_tail_by_layer[_MS_LAYERS[0]]

        # 盈亏比兑现度: **入 core 时**测算的赔率 (§10.1: 入池时测算赔率 vs 实际
        # max 上行/最大下行) vs 实际 max60 上行 / min60 下行 (2026-09-11 审计 D1:
        # 下行原用 fwd1 单日收益, 结构性偏小 → 兑现度虚高). 赔率取审批期落进
        # pool_entries payload 的 space_odds 快照 (§6.3 入闸读数, 2026-09-10 补缺);
        # 旧条目无快照 → 退「入池日前」最近一期评分行 (PIT 口径, 不再取入池后最新分).
        # 未成熟样本单列可见 (n_total/n_immature, 2026-09-11 审计 D5): 分母只含
        # 三字段齐的成熟条目, 未成熟既不进分母也不静默丢弃.
        odds_entries: list[tuple[float, float, float]] = []
        core_seen: set[tuple[str, str]] = set()
        for e in st.ms_pool_entries(layer="core", active_only=False):
            entered_s = str(e.get("entered_at") or "")[:10]
            try:
                entered = _dt.date.fromisoformat(entered_s)
            except ValueError:
                logger.debug("core 条目 entered_at 不可解析, 盈亏比兑现跳过: %r", entered_s)
                continue
            if entered >= biz_date:
                continue
            code = str(e["code"])
            if (code, entered_s) in core_seen:  # 同码同日重入/重跑只计一次
                continue
            core_seen.add((code, entered_s))
            payload = e.get("payload") or {}
            snapshot = payload.get("space_odds") or {}
            odds = _number(snapshot.get("odds_ratio")) if isinstance(snapshot, dict) else None
            if odds is None:
                score = st.ms_latest_score(
                    code,
                    before=entered,
                    path_type=str(e.get("path_type") or "") or None,
                )
                odds = _number((score or {}).get("odds_ratio"))
            up = rfn(code, entered).get("max60")
            dn = rfn(code, entered).get("min60")
            if odds is not None and up is not None and dn is not None:
                odds_entries.append((odds, float(up), float(dn)))
        payoff = payoff_realization(odds_entries, n_candidates=len(core_seen))

        # 软因子 IC: ms_board_series 换手/封单/首封 vs fwd10 (1d 可得软因子;
        # 首封/封单缺席 NULL 诚实剔除)
        factor_samples: dict[str, list[tuple[float | None, float]]] = {
            "turnover": [],
            "seal_amount": [],
            "first_seal_min": [],
        }
        for d in st.ms_board_series_dates(limit=40):
            for r in st.ms_board_series_rows(d):
                if not r.get("is_limit_up"):
                    continue
                v10 = rfn(str(r["code"]), d).get("fwd10")
                if v10 is None:
                    continue
                if r.get("turnover") is not None:
                    factor_samples["turnover"].append((_number(r.get("turnover")), float(v10)))
                if r.get("seal_amount") is not None:
                    factor_samples["seal_amount"].append(
                        (_number(r.get("seal_amount")), float(v10))
                    )
                fs = r.get("first_seal")
                if fs:
                    try:
                        hh, mm = str(fs)[:5].split(":")
                        first_min = int(hh) * 60 + int(mm)
                    except ValueError:
                        logger.debug("first_seal 格式不可解析, 首封因子剔除: %r", fs)
                        first_min = None
                    if first_min is not None:
                        factor_samples["first_seal_min"].append((float(first_min), float(v10)))
        soft_ic = soft_factor_ic(factor_samples)

        # 晋级命中率: ms_scan admitted 候选次日/3 日内再涨停
        # 特征面只取 ≤ biz_date 的序列 (盲审 L8: 历史回跑不得把未来日涨停序列
        # 当特征输入; 前向收益侧另有 rfn 的 d < biz_date 保护)
        board_by_day = {
            d: st.ms_board_series_rows(d)
            for d in st.ms_board_series_dates(limit=60)
            if d <= biz_date
        }
        promo_hit = promotion_hit_rate(board_by_day, candidates=scan_admitted)

        # 三快闸质量: 退出留痕**两腿并读** (审计 F-02, 2026-09-12).
        #
        # ① 权威腿 = ``pool_admission_log`` 的 ``ms_exit`` 层: 机械三快闸按设计**只写台账**、
        #    **不改池成员** (``ms/exits.py`` §15-3; 层名 ``POOL_LAYER_MS_EXIT``) → 原实现只读 ② 腿时
        #    机械退出在统计侧结构性不可见, 指标恒 ``insufficient_sample`` 且无从区分「样本不足」与
        #    「读错源」(权威 pool_write_retract_guard.md: 留痕层是可回放唯一凭证)。
        # ② 补充腿 = ``ms_pool_entries.exit_reason``: 人工 ``ms.cli exit`` (另写 ``ms_<layer>``
        #    台账行, 与本腿同源, 故按层过滤 ms_exit 即不重复计)。
        exits: list[tuple[str, float]] = []
        re_limit_events: list[tuple[str, str, _dt.date]] = []
        dates = sorted(board_by_day)
        journal_n = 0
        entry_n = 0
        break_ma_events: list[tuple[str, str, _dt.date]] = []

        def _note_exit(
            reason: str, code: str, ex_d: _dt.date, *, collect_break_ma: bool = False
        ) -> None:
            """记一次退出 + 误杀代理 (退出后 5 个序列日内再涨停 = 误杀).

            ``collect_break_ma``: 线闸事件 (#5227) 另入 ``break_ma_events``, 误杀读数走均线
            口径 (``_break_ma_recoveries``) 而非涨停序列 —— 与板闸 5 日再涨停并列不同读数。
            **两腿都收集**: 条目腿 (``ms_pool_entries.exit_reason``) 与台账腿
            (``pool_admission_log`` 的 ``ms_exit`` 机械三快闸) 都可能带 ``break_ma10/20``
            (A4-03: 原实现只对条目腿传 True, 机械线闸的 break_ma 事件永不进
            ``break_ma_events`` → 收回读数结构性恒 None)。两腿共用本函数 = 口径唯一
            (F-02②: 原实现只读条目腿 → 机械退出在统计侧结构性不可见)。
            """
            exits.append((reason, 1.0))
            if collect_break_ma and reason in _BREAK_MA_MA_N:
                break_ma_events.append((code, reason, ex_d))
            re_limit_events.append((reason, code, ex_d))

        try:
            journal_rows = list(st.admission_rows(pool_layer="ms_exit"))
        except Exception as exc:
            # 变量名避开 ``e``: 同函数下方 ``for e in st.ms_pool_entries(...)`` 复用
            # 该名 (异常绑定名在 except 块结束时被删除 → mypy「Trying to read deleted」)
            journal_rows = []
            logger.warning("ms_exit 退出留痕读取失败 (退出侧质量指标不完整): %s", str(exc)[:80])
        for row in journal_rows:
            if str(row.get("decision") or "") != "rejected":
                continue  # ms_exit 只写 rejected; 其余决策不属退出事件
            reason = str(row.get("reason") or "")
            if not reason:
                continue
            # 历史回放不得把未来退出计入触发率或误杀率。
            _j_day = _iso_day(row.get("biz_date"))
            if _j_day is None or _j_day > biz_date:
                continue
            journal_n += 1
            _note_exit(
                reason,
                str(row.get("code") or "").strip(),
                _j_day,
                collect_break_ma=True,
            )
        for layer in ("watch", "core"):
            for e in st.ms_pool_entries(layer=layer, active_only=False):
                reason = str(e.get("exit_reason") or "")
                if not reason:
                    continue
                # as-of 上界 (IG-2): 条目腿退出时刻晚于 biz_date 的行不进本窗
                _ex_day = _iso_day(str(e.get("exited_at") or "")[:10])
                if _ex_day is None or _ex_day > biz_date:
                    continue
                entry_n += 1
                _note_exit(
                    reason,
                    str(e["code"]),
                    _ex_day,
                    collect_break_ma=True,
                )
        if not exits:
            logger.warning(
                "退出侧留痕为 0 (pool_admission_log.ms_exit 与 ms_pool_entries 两腿皆空): "
                "三快闸退出质量指标结构性不可产出 (机械退出未接线/人工退出未发生)"
            )
        # 线闸误杀读数 (§10.1「break_ma 后 10 日收回比例」, 2026-09-12 补缺 #5227):
        # 逐事件 0/1 只在装配侧算 (纯函数侧无 IO), 未成熟/缺数据不进分母; 无
        # break_ma 事件时**不装载行情** (不空跑取数); 装载器缺省与线闸同一权威
        if break_ma_events:
            from my_trader_pkg.intel.lt.factors import PRICE_LOOKBACK_DAYS

            break_ma_loader = price_loader or _default_price_loader
            recover_10d = _break_ma_recoveries(
                break_ma_events,
                price_loader=break_ma_loader,
                biz_date=biz_date,
                lookback_days=PRICE_LOOKBACK_DAYS,
            )
        else:
            recover_10d = {}
        re_limit_5d, incomplete_hits = _exit_re_limit_samples(
            re_limit_events,
            board_by_day,
            as_of=biz_date,
            xtdata=xtdata,
            universe_reader=lambda day: st.universe_rows(day),
        )
        exit_quality = exit_gate_quality(
            exits,
            re_limit_5d=re_limit_5d,
            re_limit_incomplete_hits=incomplete_hits,
            recover_10d=recover_10d,
        )

        # ---- 情绪闸规避 A 杀 (§10.1 核心, 2026-09-10 补缺): 各环境档 ms.scan
        # 候选前向 20 日对照; 档读数取 env 文件 (缺失日不参与统计, 不补档) ----
        board_dates = dates
        env_by_day: dict[_dt.date, str] = {}
        for d in sorted({d for d, _ in scan_admitted} | set(board_by_day)):
            stage = _read_env_stage(cfg, d)
            if stage:
                env_by_day[d] = stage
        cand_fwd20: dict[tuple[_dt.date, str], float] = {}
        for d, code in scan_admitted:
            v20 = rfn(code, d).get("fwd20")
            if v20 is not None:
                cand_fwd20[d, code] = float(v20)

        def _baseline_fwd20(day: _dt.date, n: int) -> list[float]:
            """同日可投域随机抽 n 只 (≤_BASELINE_MAX_PER_DAY) 的成熟 fwd20 样本."""
            pool = ufn(day)
            if not pool or n <= 0:
                return []
            picks = rng.sample(pool, min(n, _BASELINE_MAX_PER_DAY, len(pool)))
            out: list[float] = []
            for pick in picks:
                v = _number(rfn(pick, day).get("fwd20"))
                if v is not None:
                    out.append(float(v))
            return out

        env_avoidance = env_stage_avoidance(
            env_by_day, cand_fwd20, baseline_builder=_baseline_fwd20
        )

        # ---- 路径分型错配代价 (§10.1 核心, §1.2 点名的最大亏损源): 判型口径
        # (ms_scores.path_type) vs ex-post 5 日晋级 / 最优持有口径 ----
        # 同 (码, 判型日) 只取一条 (2026-09-11 审计 D3): 双引擎同日同码各留一行是
        # §6.2 明文设计, 全量纳入会让同一事件同时进 board 组与 trend 间歇组 (幽灵
        # 错配) 并虚增判型样本; 引擎 A (engine=board) 是 §6.2 机械判型权威, 优先
        # 取它, 无板型行才用 trend/其他引擎行.
        typed_by_key: dict[tuple[_dt.date, str], dict[str, Any]] = {}
        for score_date in st.ms_score_dates(limit=60):
            if score_date > biz_date:
                continue
            for row in st.ms_scores_rows(score_date):
                path_type = str(row.get("path_type") or "")
                if path_type not in ("board_leader", "trend_surge"):
                    continue
                code = str(row.get("code") or "")
                if not code:
                    continue
                key = (score_date, code)
                prio = 0 if str(row.get("engine") or "") == "board" else 1
                prev_item = typed_by_key.get(key)
                if prev_item is not None and prev_item["prio"] <= prio:
                    continue  # 已有同级或更高优先级行 (板型行优先)
                typed_by_key[key] = {"prio": prio, "path_type": path_type, "row": row}
        typed_samples: list[dict[str, Any]] = []
        for (score_date, code), item in sorted(typed_by_key.items()):
            row = item["row"]
            idx = board_dates.index(score_date) if score_date in board_dates else -1
            board_count = _number((row.get("payload") or {}).get("board_count"))
            is_limit = any(
                str(r.get("code")) == code and r.get("is_limit_up")
                for r in board_by_day.get(score_date) or []
            )
            if board_count is not None and board_count > 0:
                is_limit = True
            promoted: bool | None = None
            # 5 日前向窗口须完全落在 board_dates 内才判成熟 (2026-09-11 第二轮
            # 审计: 窗口截断仍计 promoted=False 会把未成熟样本当「未晋级」计入
            # 分母, 与 #4997 修的晋级分母污染同族)
            if _forward_window_mature(idx, len(board_dates)):
                promoted = False
                for j in range(idx + 1, idx + 6):
                    if any(
                        str(r.get("code")) == code and r.get("is_limit_up")
                        for r in board_by_day[board_dates[j]]
                    ):
                        promoted = True
                        break
            v20 = rfn(code, score_date).get("fwd20")
            typed_samples.append(
                {
                    "path_type": item["path_type"],
                    "is_limit_up_on_score_day": bool(is_limit),
                    "promoted_5d": promoted,
                    "fwd20": float(v20) if v20 is not None else None,
                }
            )
        mismatch = path_mismatch_cost(typed_samples)

        # ---- 回撤治理 (§10.1 代理口径): ms.core 持仓窗口逐日等权收益 (fwd1 均值)
        # vs 同日可投域随机等权基线; 交易日来源 = ms_scan 候选日 ∪ env 文件日
        # (不新建交易日历)。无真实成交账本 → 等权代理, P4 仿真户启用后由账本替换 ----
        core_windows: list[tuple[str, _dt.date, _dt.date | None]] = []
        for e in st.ms_pool_entries(layer="core", active_only=False):
            code = str(e.get("code") or "")
            window_start = _iso_day(e.get("entered_at"))
            if not code or window_start is None:
                logger.debug("core 条目 entered_at 不可解析, 回撤治理跳过: %r", e.get("entered_at"))
                continue
            core_windows.append((code, window_start, _iso_day(e.get("exited_at"))))

        portfolio_daily: list[tuple[str, float]] = []
        baseline_daily: list[tuple[str, float]] = []
        hold_kill_n = hold_kill_total = 0
        base_kill_n = base_kill_total = 0
        for d in sorted({day for day, _ in scan_admitted} | set(env_by_day)):
            if d > biz_date:
                continue
            # 退出日仍计入 (当日卖出仍承担当日收益), 未退出条目恒在池
            held = [
                code
                for code, entered, exited in core_windows
                if entered <= d and (exited is None or d <= exited)
            ]
            if not held:
                continue
            held_r1 = [_number(rfn(code, d).get("fwd1")) for code in held]
            valid_r1 = [v for v in held_r1 if v is not None]
            if not valid_r1:
                continue  # 无成熟样本的交易日不进曲线 (诚实跳过)
            portfolio_daily.append((d.isoformat(), round(sum(valid_r1) / len(valid_r1), 6)))
            for code in held:
                v20 = _number(rfn(code, d).get("fwd20"))
                if v20 is not None:
                    hold_kill_total += 1
                    hold_kill_n += int(v20 <= _A_KILL_THRESHOLD)
            pool = ufn(d)
            if not pool:
                continue
            picks = rng.sample(pool, min(len(held), _BASELINE_MAX_PER_DAY, len(pool)))
            base_r1 = [_number(rfn(pick, d).get("fwd1")) for pick in picks]
            base_valid = [v for v in base_r1 if v is not None]
            if base_valid:
                baseline_daily.append((d.isoformat(), round(sum(base_valid) / len(base_valid), 6)))
            for pick in picks:
                v20 = _number(rfn(pick, d).get("fwd20"))
                if v20 is not None:
                    base_kill_total += 1
                    base_kill_n += int(v20 <= _A_KILL_THRESHOLD)
        drawdown = drawdown_governance(
            portfolio_daily,
            baseline_daily,
            (hold_kill_n, hold_kill_total),
            (base_kill_n, base_kill_total),
        )

        # 连板型赔率敏感性 (§6.3 常设报告): 历史涨停样本 (H_now ≥ 2, 板块 r)
        odds_samples: list[tuple[int, float]] = []
        for rows in board_by_day.values():
            for r in rows:
                if not r.get("is_limit_up"):
                    continue
                h_now = int(r.get("board_count") or 0)
                if h_now < 2:
                    continue
                r_pct = r.get("limit_pct")
                if r_pct is None:
                    continue  # 涨停幅度缺失 → 该样本剔除 (不按 10cm 兜底编造 r)
                odds_samples.append((h_now, float(r_pct)))
        odds_sensitivity = board_odds_sensitivity(
            odds_samples,
            downside=float(cfg.ms_board_downside_pessimistic),
            odds_min=float(cfg.ms_board_odds_min),
        )

        # PIT 边界 (§10.2): 弱转强因子回测以 auction_full 积累起点为界, 不编造
        # 历史竞价数据; 起点由数据目录实扫描得出 (禁硬编码); ms_board_series 自
        # 2023-01 起可重建, 竞价口径从积累日起
        auction_start = _auction_full_start(cfg)
        pit_boundary = {
            "auction_full_start": auction_start,
            "note": (
                "竞价弱转强因子 (auction_strength) 回测以 auction_full 积累起点为界"
                + (f" ({auction_start})" if auction_start else " (数据目录缺失/空, 起点不可确认)")
                + ", 此前的弱转强信号为 1d 降级口径 (scope=1d_degraded, catalyst)"
            ),
            "board_series_start": "2023-01-01",
        }

        report = {
            "date": biz_date.isoformat(),
            "min_events": min_events,
            "layers": layers,
            "doubling_rate": doubling,
            "signal_hit_rate": signal_stats,
            # 顶层 = ms_scan 切片 (向后兼容), 分层读数在 *_by_layer (§10.1「各层」)
            "expected_excess": expected_excess,
            "expected_excess_by_layer": expected_excess_by_layer,
            "right_tail": right_tail,
            "right_tail_by_layer": right_tail_by_layer,
            "payoff_realization": payoff,
            "soft_factor_ic": soft_ic,
            "promotion_hit_rate": promo_hit,
            "exit_gate_quality": exit_quality,
            "env_stage_avoidance": env_avoidance,
            "path_mismatch_cost": mismatch,
            "drawdown_governance": drawdown,
            "board_odds_sensitivity": odds_sensitivity,
            "pit_boundary": pit_boundary,
            "payload_hash": payload_hash(
                [
                    layers,
                    doubling,
                    signal_stats,
                    expected_excess,
                    expected_excess_by_layer,
                    right_tail,
                    right_tail_by_layer,
                    payoff,
                    soft_ic,
                    promo_hit,
                    exit_quality,
                    env_avoidance,
                    mismatch,
                    drawdown,
                    odds_sensitivity,
                    # PIT 边界进哈希 (2026-09-11 审计 D6): 竞价口径起点变化
                    # (auction_full 目录新增) 必须使同日报告哈希变化, 不得被
                    # 误判为幂等重算.
                    pit_boundary,
                ]
            ),
            # 装配计数 (2026-09-11 审计 D5): 事件总数 vs 成熟样本数可见 —— 供审计
            # 判断 insufficient_sample 是「样本不足」还是「装配丢样本」.
            "data_assembly": {
                "scan_admitted_events": len(scan_admitted),
                # 顶层两键保 ms_scan 语义 (2026-09-12 期望超额/右尾改按层装配后,
                # 原局部变量消失; 取分层计数表同一份读数, 不重算第二遍)
                "admitted_fwd20_matured": matured_by_layer[_MS_LAYERS[0]]["fwd20"],
                "admitted_fwd60_matured": matured_by_layer[_MS_LAYERS[0]]["fwd60"],
                "admitted_by_layer": admitted_by_layer,
                "matured_by_layer": matured_by_layer,
                "core_payoff_candidates": len(core_seen),
                "typed_samples": len(typed_samples),
                # 线闸误杀读数装配计数: 事件数 vs 可判 (成熟) 样本数 (#5227)
                "break_ma_exit_events": len(break_ma_events),
                "break_ma_recover_matured": sum(len(v) for v in recover_10d.values()),
                # 退出侧留痕来源分解 (审计 F-02②, 2026-09-12): 供审计区分
                # 「样本不足」与「读错源/链路未接线」—— 两腿皆空时上面另有 WARNING
                "exit_rows": {"journal_ms_exit": journal_n, "pool_entries": entry_n},
                # 取数完整度 (MS-N09): 注入 returns_fn 时不经本批行情 → None
                "fetch_integrity": dict(ledger.counts) if returns_fn is None else None,
            },
        }
        vdir = cfg.ms_dir / "validation"
        vdir.mkdir(parents=True, exist_ok=True)
        path = vdir / f"ms_validate_{biz_date.strftime('%Y%m%d')}.json"
        if returns_fn is None and ledger.systemic:  # 系统性取数失败: 只落回执, 不覆盖旧报告
            return fetch_failure_result(path, "ms.validate", biz_date, dict(ledger.counts))
        atomic_write_json(path, report)
        degraded = bool(layers) and all(l["conclusion"] == "insufficient_sample" for l in layers)
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"ms_validate 完成: 分层 cohort / 翻倍兑现率 / 信号命中率 / 期望超额 / "
                f"右尾厚度 / 盈亏比兑现 / 软因子 IC / 晋级命中 / 三快闸质量 / "
                f"连板赔率敏感性 / "
                f"情绪闸规避 / 路径错配 / 回撤治理 → {path} "
                f"(样本不足项已 insufficient_sample 诚实标记)"
            ),
            "stats": {
                "path": str(path),
                "layers": {l["pool_layer"]: l["conclusion"] for l in layers},
                "doubling_rate": doubling["conclusion"],
                "signal_hit_rate": [s["conclusion"] for s in signal_stats],
                "expected_excess": {k: v["conclusion"] for k, v in expected_excess.items()},
                "right_tail": {k: v["conclusion"] for k, v in right_tail.items()},
                "payoff_realization": payoff["conclusion"],
                "soft_factor_ic": soft_ic["conclusion"],
                "promotion_hit_rate": promo_hit["conclusion"],
                "exit_gate_quality": exit_quality["conclusion"],
                "board_odds_sensitivity": odds_sensitivity["conclusion"],
                "env_stage_avoidance": env_avoidance["conclusion"],
                "path_mismatch_cost": mismatch["conclusion"],
                "drawdown_governance": drawdown["conclusion"],
                # P-02 触发器读数 (2026-09-13 业主拍板 B 方案): 同码同日跨引擎
                # admitted 覆盖组数, ≥20 组或 ≥5% 启动 engine 维裁决复评
                "engine_collision_groups": st.admission_engine_collision_count("ms_scan"),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "run_ms_validate",
    # 指标纯函数 re-export (单一权威在 ms.validate_metrics)
    "_a_kill_rate",
    "_auction_full_start",
    "_bh_fdr",
    "_max_drawdown",
    "_read_env_stage",
    "_spearman",
    "board_odds_sensitivity",
    "drawdown_governance",
    "env_stage_avoidance",
    "expected_excess_vs_baseline",
    "exit_gate_quality",
    "path_mismatch_cost",
    "payoff_realization",
    "promotion_hit_rate",
    "right_tail_vs_baseline",
    "soft_factor_ic",
]
