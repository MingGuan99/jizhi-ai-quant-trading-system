"""intel 淘汰 cohort 追踪与分层验证周批 (股票池建设方案 SPEC 20260824 §9/§11).

- run_cohort: 周五盘后批. 统计窗口内各层 admitted/rejected 的前向收益
  (T+1 开盘→收盘 fwd1, T+1 开盘→T+5 收盘 fwd5), kill_ratio = rejected 均值
  / admitted 均值; 连续 2 周 ≥1 触发「过滤器错杀」告警 (参数复核入口).
  样本门槛: 窗口 ≥5 个准入日志日，按 T+1/T+5 分别统计截至报告日已成熟、
  有限的有效收益；每层两侧各 ≥20 才展示该期限完整统计。错杀结论用 T+1，
  分母不足时 insufficient_sample 诚实标记 (不产出结论).
- run_layer_validate: 分层阶段指标周报 (pass rate / 换手 / kill_ratio /
  各层前向收益), 数据全部来自既有产物 (admission_log / pool_cohort_stats
  / reconcile), 不新建算法.

确定性: 纯规则统计无 LLM; 幂等 (同日重跑覆盖).
用法: python -m my_trader_pkg.intel.run_batch --batch cohort
      python -m my_trader_pkg.intel.run_batch --batch layer_validate
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.market.trading_session import is_trading_day_strict, next_trading_day
from my_trader_pkg.market.xtdata_bar_dates import normalize_daily_trade_dates


logger = logging.getLogger("intel.cohort")

# 统计层必须覆盖 pool_admission_log 的全部写入层 (SPEC §9.1 + run_batch
# 实际写入点), 漏一层即「写而不读」——该层留痕永不进 cohort/layer_validate.
# 2026-09-08 (审计 POOL-P2-04): 补集合竞价并行管线三层 (#4803, 2026-09-07 落地) ——
# call_auction_pool.py 实写 call_auction_primary/mid/high 三层留痕 (生产库
# 2026-09-08 已有 558 行), 但本枚举未跟 → 周批错杀/错留统计对新管线完全失明
# (M-11 写而不读)。同批把 tests/test_intel_cohort.py 的防复发钉从「硬编码清单」
# 升级为「机械扫描 intel 生产码写入层」, 新增层漏登记即红。
_LAYERS = (
    "primary",
    "mid",
    "high",
    "call_auction_primary",
    "call_auction_mid",
    "call_auction_high",
    "horizon_short",
    "horizon_mid",
    "horizon_long",
    "d1",
    "gate0910",
    "auction_watch",
    "deployed",
    # 长中线留痕按独立层进入短期错杀观察；不并入主链成员域，
    # 也不替代 mt_validate 的长期收益/兑现率验证。
    "lt_primary",
    "lt_watch",
    "lt_core",
    "lt_hypothesis",
    "mt_scan",
    "mt_watch",
    "mt_core",
    # 中短线四层同样进入独立短期错杀观察，不替代 ms_validate 的专项验证。
    "ms_scan",
    "ms_watch",
    "ms_core",
    "ms_hypothesis",
    # 三快闸机械退出留痕层 (SPEC §8.3/§15-3): 2026-09-13 接线前无写入方, 接入
    # ms_scan 批尾后开始产出; 与上方 ms_* 四层并列进入短期错杀观察 (接通即产出)。
    "ms_exit",
    # bc 作顶泳道写入层 (SPEC 20260912; 2026-09-14 逐行精读审计核实): 该层混写
    # admitted/rejected/exited 三类决策 —— 统计语义侧由 ``admission_events``
    # 统一过滤 (只收 admitted/rejected), exited 是入池后的了结事件, 不会污染
    # kill_ratio; 但不登记则该层整体写而不读 (同型第三次: #4803 集合竞价三层 /
    # ms_exit / 本次 bc_scan; 生产库 2026-09-14 实测 bc_scan 已写 89 行留痕,
    # pool_cohort_stats 零行)。
    "bc_scan",
    # bc.watch 研究批写入层 (SPEC 20261130 §8/§9; #11549 落地): research.py /
    # watch_sign.py 实写 admitted/rejected/exited 三类 ``bc_watch`` 留痕 —— 与
    # bc_scan 一样由 ``admission_events`` 过滤掉 exited; 不登记则该层整体写而不读
    # (同型第四次, gate pytest-intel-domain / test_layers_cover_all_written_layers 抓出)。
    "bc_watch",
    # 短线泳道写入层 (SPEC 20260909 v1.1 §8.1): st_scan 当日写入,
    # st_watch/st_core 随 P4/P5 落地写入 (预登记防同型复发)
    "st_scan",
    "st_watch",
    "st_core",
)
_WINDOW_DAYS = 5  # 样本窗口 (准入日志日数, 周批=最近 5 个交易日)
_MIN_WINDOW_DAYS = 5  # <5 日不结论 (SPEC §11.3 纪律延伸)


def symbol_fwd_window(
    xtdata: Any,
    sym: str,
    biz_date: _dt.date,
    *,
    horizons: tuple[int, ...] = (1, 5),
    path_days: int = 0,
    hl_days: int = 0,
    as_of: _dt.date | None = None,
) -> dict[str, float | None]:
    """单次取数的「T+1 开盘锚点」窗口统计 —— 前向收益窗口口径的**单一权威**.

    键面:
    - ``fwd{h}``: T+1 开盘 → T+h 收盘收益 (h ∈ horizons, 市场日口径);
    - ``max_close_{p}`` / ``min_close_{p}``: 窗口前 p 根内最高/最低收盘 / T+1 开盘 − 1
      (``path_days=p>0`` 时; 路径兑现度读数, 与 ms_validate 兑现率同「窗口极值」口径);
    - ``mfe_{n}`` / ``mae_{n}``: 窗口前 n 根内最高/最低**价** / T+1 开盘 − 1
      (``hl_days=n>0`` 时; 见顶率/可买率口径, 2026-12-09 裁决);
    - ``t1_open`` / ``t1_high`` / ``t1_close``: T+1 bar 原始三价 (可买率与 fade 口径)。

    窗口起点 = ``biz_date`` 次日的首根 bar (= 信号日次日开盘成交, SPEC 2026-08-24 §10.2 /
    st SPEC 20260909 §10.2「收盘后生效、次日 next_open 成交」); 取数上界 =
    ``biz_date + span*2+3`` 天 (span = max(horizons, path_days)), ``as_of`` 只做**截断**
    (PIT: 不回看未来日), 事件日 ≥ as_of → 全 None (未成熟)。

    诚实缺段 (全部 None, 不占位): 代码路由失败 / 取数异常 / 无 bar / 锚点 open 无效 /
    期限 bar 数不足 / 该期限 close 脏 (≤0 或非有限); ``path_days`` 要求窗口内每一根 close
    都有效, 否则路径读数 None (「窗口未走完 → 不算」)。

    **T+1 bar 脏 → 全期限不给结论** (horizons 含 1 时): 同源 bar 序列不出一半结论,
    该守卫与 2026-09-08 修复的 `fwd1`/`fwd5` 对称口径一致
    (tests/test_intel_cohort_fwd1_zero_close_20260908.py)。
    """
    hs = tuple(dict.fromkeys(int(h) for h in horizons if int(h) >= 1))
    result: dict[str, float | None] = {f"fwd{h}": None for h in hs}
    if path_days > 0:
        result[f"max_close_{path_days}"] = None
        result[f"min_close_{path_days}"] = None
    if hl_days > 0:
        result[f"mfe_{hl_days}"] = None
        result[f"mae_{hl_days}"] = None
    result["t1_open"] = None
    result["t1_high"] = None
    result["t1_close"] = None
    if not sym or not hs or (as_of is not None and biz_date >= as_of):
        return result
    span = max(max(hs), path_days, hl_days)
    sessions: list[_dt.date] = []
    cursor = biz_date
    for _ in range(span):
        cursor = next_trading_day(cursor)
        if as_of is not None and cursor > as_of:
            break
        if not is_trading_day_strict(cursor):
            break  # 日历近似不能推进 T+n，仅保留已经证实的日期。
        sessions.append(cursor)
    if not sessions:
        return result
    try:
        start = sessions[0].strftime("%Y%m%d")
        end = sessions[-1].strftime("%Y%m%d")
        # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
        # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
        data = xtdata.get_market_data_ex(
            [], [sym], period="1d", start_time=start, end_time=end, fill_data=False
        )
    except Exception as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 取数失败按数据缺失
        # 处理但留痕, 便于排查行情源异常 (不炸批语义不变).
        logger.debug("cohort 前向收益取数异常 (按数据缺失): %s %r", sym, e)
        return result
    df = (data or {}).get(sym)
    if df is None or len(df) == 0:
        return result
    try:
        trade_dates = normalize_daily_trade_dates(df, context=f"cohort 前向收益 {sym}")
        bars: dict[_dt.date, Any] = {}
        duplicated: set[_dt.date] = set()
        for day, bar in zip(trade_dates, df.itertuples(index=False), strict=True):
            if day in bars:
                duplicated.add(day)
            bars[day] = bar
        for day in duplicated:
            bars.pop(day)
    except (TypeError, ValueError, OverflowError) as exc:
        logger.debug("cohort 前向收益行情日期无法核验: %s %s", sym, exc)
        return result
    first = bars.get(sessions[0])
    if first is None:
        return result
    op = float(getattr(first, "open", 0) or 0)
    c1 = float(getattr(first, "close", 0) or 0)
    hi1 = float(getattr(first, "high", 0) or 0)
    result["t1_open"] = round(op, 6) if math.isfinite(op) and op > 0 else None
    result["t1_high"] = round(hi1, 6) if math.isfinite(hi1) and hi1 > 0 else None
    result["t1_close"] = round(c1, 6) if math.isfinite(c1) and c1 > 0 else None
    # R2-B6 (B6-04): fill/停牌缺口的 NaN 放行 (op<=0 对 NaN 恒 False) →
    # f1a 均值 NaN → conclusion ok 先入库、报告落盘处 allow_nan=False 炸周批
    if not (math.isfinite(op) and math.isfinite(c1)) or op <= 0:
        return result
    if 1 in hs and c1 <= 0:
        # 与下方各期限 close 的 ``> 0`` 守卫对称 (审计 POOL-P2-05): 脏 bar (open>0 而
        # close=0/None) 会让 fwd1 = 0/op - 1 = -1.0 (伪 -100%), 拉低该层 admitted
        # 均值 → kill_ratio 虚高 → 误报「过滤器错杀」告警触发参数复核。
        # 数据不足按全 None 诚实缺段, 禁止占位数字 (SPEC §11.3 纪律)。
        logger.debug("cohort 前向收益脏 close 跳过: %s close=%r", sym, c1)
        return result
    for h in hs:
        if len(sessions) < h:
            continue
        close = float(getattr(bars.get(sessions[h - 1]), "close", 0) or 0)
        if math.isfinite(close) and close > 0:
            result[f"fwd{h}"] = round(close / op - 1.0, 6)
    if 0 < path_days <= len(sessions):
        closes = [float(getattr(bars.get(day), "close", 0) or 0) for day in sessions[:path_days]]
        if all(math.isfinite(c) and c > 0 for c in closes):
            result[f"max_close_{path_days}"] = round(max(closes) / op - 1.0, 6)
            result[f"min_close_{path_days}"] = round(min(closes) / op - 1.0, 6)
    if 0 < hl_days <= len(sessions):
        highs = [float(getattr(bars.get(day), "high", 0) or 0) for day in sessions[:hl_days]]
        lows = [float(getattr(bars.get(day), "low", 0) or 0) for day in sessions[:hl_days]]
        if all(math.isfinite(x) and x > 0 for x in highs + lows):
            result[f"mfe_{hl_days}"] = round(max(highs) / op - 1.0, 6)
            result[f"mae_{hl_days}"] = round(min(lows) / op - 1.0, 6)
    return result


def fwd_returns(
    xtdata: Any,
    biz_date: _dt.date,
    code: str,
    *,
    horizon: int = 5,
    as_of: _dt.date | None = None,
) -> tuple[float | None, float | None]:
    """(fwd1, fwd5): T+1 开盘→收盘 与 T+1 开盘→T+5 收盘 (市场日口径).

    as_of 限制可见行情日，未成熟收益不读取未来行情；省略时兼容原完整窗口。
    数据不足 (新股/停牌) 返回 (None, None); xtdata 取数异常按数据缺失.
    实现 = :func:`symbol_fwd_window` 薄封装 (窗口/守卫口径单一权威, 见该函数)。
    """
    try:
        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

        sym = route_plain_to_xt_symbol(code)
    except Exception as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 路由失败按数据缺失留痕.
        logger.debug("cohort 前向收益代码路由异常 (按数据缺失): %s %r", code, e)
        return None, None
    if not sym:
        return None, None
    out = symbol_fwd_window(xtdata, sym, biz_date, horizons=(1, int(horizon)), as_of=as_of)
    return out["fwd1"], out[f"fwd{int(horizon)}"]


def _mean(vals: list[float]) -> float | None:
    if not vals:
        return None
    return round(sum(vals) / len(vals), 6)


def _churn(
    admitted_by_day: dict[_dt.date, set[str]], d: _dt.date, prev_day: _dt.date | None
) -> float | None:
    """相邻**市场日** admitted 集合换手 (1 − Jaccard).

    prev_day 必须显式传入 (window 内相邻配对) —— 自然日 ``d - 1day`` 在
    周一/节假日后必空, 每周系统性丢失换手样本 (周五→周一对无法计算).
    """
    if prev_day is None:
        return None
    today_set = admitted_by_day.get(d)
    prev_set = admitted_by_day.get(prev_day)
    if not today_set or not prev_set:
        return None
    union = today_set | prev_set
    if not union:
        return None
    return round(1.0 - len(today_set & prev_set) / len(union), 4)


def admission_events(
    st: Any, *, pool_layer: str, until: _dt.date
) -> dict[tuple[_dt.date, str], str]:
    """``pool_admission_log`` → {(日, 码): 决策}; 同日同码只算一个事件样本.

    去重防重跑灌水 (2026-09-11 ms 审计 §7#2/N3/N13): ``log_admissions`` 改幂等
    写前的存量重复行 (生产库实测 19,440 行/45%) 与跨引擎同日多行不去重, 「2 个
    真实候选重跑 15 次」即凑满样本门槛得假 ok. **单一权威来源** ——
    ``cohort._layer_events`` (窗口两列) / ``ms.validate._admission_events`` /
    ``mt.validate`` 分层块共用本函数 (后两者转发), 不得再写第二份同语义去重
    (authority_sources 禁双实现).

    键**不带引擎维、且 admitted 优先于 rejected** —— 这是硬契约 (2026-09-11
    晚轮审计 P1, 同型见 #5019/#5032): ``pool_admission_log`` 表本身没有引擎列,
    而 ms 三个引擎全部写同一 ``pool_layer="ms_scan"`` (引擎 A 板型 ``ms_scan``
    16:25 / 引擎 B 趋势 ``ms_trend`` 18:55 / 引擎 C 事件同层)。
    ``admission_rows`` 按 ``ORDER BY biz_date, id`` 返回, 故简单赋值 =
    last-write-wins = 「后跑的引擎说了算」: 引擎 B 候选是全可投域按
    ``ms_primary_hard_cap`` 截断, 对板型龙头多判 rejected (EPS 情景缺位),
    会把引擎 A 当日 admitted 的事件整条抹掉 —— §10.1 期望超额 / 右尾厚度 /
    晋级命中率 / 软因子 IC 的 admitted 侧样本既缩水又系统性偏移 (只剩晚批
    引擎口味的票), 且被报成「样本不足」而非「装配丢样本」。
    改为「任一引擎准入过 → 该 (日, 码) 计 admitted」: 防灌水与不丢准入事实
    兼得。``until`` 上界 = 只取 ≤ until 的留痕 (PIT 边界, 不回看未来日)。

    键**有意**不带引擎维 (2026-09-13 审计 F-07 裁决, 正文见
    ``store.log_admissions`` docstring): 引擎归因走 ``payload.engine``
    (三引擎 ms_scan 写侧恒写), 不并入本键、也不并入 ``pool_admission_log``
    物理键 —— 本函数是按「事件样本」而非「引擎结论」聚合, 再挂引擎维即变
    第二语义。
    """
    events: dict[tuple[_dt.date, str], str] = {}
    for row in st.admission_rows(pool_layer=pool_layer):
        try:
            d = _dt.date.fromisoformat(str(row["biz_date"]))
        except ValueError:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 脏日期行跳过但留痕
            logger.debug("%s admission 行 biz_date 不可解析, 跳过: %r", pool_layer, row["biz_date"])
            continue
        if d > until:
            continue
        code = str(row["code"] or "")
        if not code:
            continue
        decision = row["decision"]
        if decision not in ("admitted", "rejected"):
            continue
        if events.get((d, code)) == "admitted":
            continue  # admitted 不被任何后续 rejected 覆盖 (跨引擎 / 重跑同理)
        events[d, code] = decision
    return events


def _layer_events(
    st: Any,
    layer: str,
    window: list[_dt.date],
) -> tuple[list[tuple[_dt.date, str]], list[tuple[_dt.date, str]]]:
    """窗口内 (biz_date, code) 准入/淘汰事件两列.

    去重与「admitted 优先」口径单一权威 = :func:`admission_events` (本函数只做
    窗口集合过滤: ``window`` 是准入日志日的显式集合, 不假定连续交易日).
    """
    if not window:
        return [], []
    allowed = set(window)
    admitted: list[tuple[_dt.date, str]] = []
    rejected: list[tuple[_dt.date, str]] = []
    for (d, code), decision in admission_events(st, pool_layer=layer, until=max(window)).items():
        if d not in allowed:
            continue
        (admitted if decision == "admitted" else rejected).append((d, code))
    return admitted, rejected


def _layer_stats(
    st: Any,
    layer: str,
    window: list[_dt.date],
    cfg: IntelConfig,
    xtdata: Any,
    *,
    as_of: _dt.date | None = None,
) -> dict[str, Any]:
    admitted, rejected = _layer_events(st, layer, window)
    stat: dict[str, Any] = {
        "pool_layer": layer,
        "n_admitted": len(admitted),
        "n_rejected": len(rejected),
        "conclusion": "insufficient_sample",
        "kill_ratio": None,
    }
    f1a: list[float] = []
    f1r: list[float] = []
    f5a: list[float] = []
    f5r: list[float] = []
    for d, code in admitted:
        f1, f5 = fwd_returns(xtdata, d, code, as_of=as_of)
        if f1 is not None and math.isfinite(f1):
            f1a.append(f1)
        if f5 is not None and math.isfinite(f5):
            f5a.append(f5)
    for d, code in rejected:
        f1, f5 = fwd_returns(xtdata, d, code, as_of=as_of)
        if f1 is not None and math.isfinite(f1):
            f1r.append(f1)
        if f5 is not None and math.isfinite(f5):
            f5r.append(f5)
    stat["n_evaluable"] = {
        "fwd1": {"admitted": len(f1a), "rejected": len(f1r)},
        "fwd5": {"admitted": len(f5a), "rejected": len(f5r)},
    }
    window_ready = len(window) >= _MIN_WINDOW_DAYS
    stat["sample_status"] = {}
    for horizon, admitted_values, rejected_values in (("fwd1", f1a, f1r), ("fwd5", f5a, f5r)):
        ready = (
            window_ready
            and min(len(admitted_values), len(rejected_values)) >= cfg.cohort_min_events
        )
        stat["sample_status"][horizon] = "sufficient_sample" if ready else "insufficient_sample"
        for side, values in (("admitted", admitted_values), ("rejected", rejected_values)):
            stat[f"{horizon}_{side}"] = (
                _mean(values) if window_ready and len(values) >= cfg.cohort_min_events else None
            )
    # kill_ratio = rejected/admitted (SPEC §9.2); 分母非正时比值语义失真,
    # 记 None 并改按水平比较判定 (淘汰组 > 准入组 = 过滤器错杀)
    overkill = False
    if stat["fwd1_admitted"] is not None and stat["fwd1_rejected"] is not None:
        if stat["fwd1_admitted"] > 0:
            stat["kill_ratio"] = round(stat["fwd1_rejected"] / stat["fwd1_admitted"], 4)
            overkill = stat["kill_ratio"] >= cfg.kill_ratio_alarm
        else:
            stat["kill_ratio"] = None
            overkill = stat["fwd1_rejected"] > stat["fwd1_admitted"]
    # 换手: 窗口内日换手均值 (相邻市场日 admitted 集合 Jaccard, 周一/节后不丢样本)
    admitted_by_day: dict[_dt.date, set[str]] = {}
    for d, code in admitted:
        admitted_by_day.setdefault(d, set()).add(code)
    churns = [
        c
        for i, d in enumerate(window)
        if (c := _churn(admitted_by_day, d, window[i - 1] if i > 0 else None)) is not None
    ]
    stat["churn_mean"] = _mean(churns)
    stat["churn_days_over"] = sum(1 for c in churns if c is not None and c > cfg.churn_warn)
    if not window_ready:
        stat["reason"] = f"样本窗口 {len(window)} 日 < {_MIN_WINDOW_DAYS}, 不结论"
        return stat
    if len(admitted) < cfg.cohort_min_events or len(rejected) < cfg.cohort_min_events:
        stat["reason"] = (
            f"事件数不足 (admitted {len(admitted)} / rejected {len(rejected)} "
            f"< {cfg.cohort_min_events}), 不结论"
        )
        return stat
    if stat["sample_status"]["fwd1"] != "sufficient_sample":
        stat["reason"] = (
            f"T+1 成熟有效收益不足 (admitted {len(f1a)} / rejected {len(f1r)} "
            f"< {cfg.cohort_min_events}), 不结论"
        )
        return stat
    stat["conclusion"] = "overkill" if overkill else "ok"
    return stat


def _prev_conclusions(st: Any, layer: str, *, exclude_stat_date: str) -> list[str]:
    """该层此前各周 conclusion (升序旧→新), 用于连续 2 周错杀告警.

    exclude_stat_date 排除本周已落行 —— run_cohort 幂等重跑时本周记录
    已在库, 不过滤会让「上周」读到本周自己, alarm 恒真误报.
    """
    out: list[str] = []
    for row in st.cohort_rows(pool_layer=layer, limit=8):
        if str(row.get("stat_date") or "") == exclude_stat_date:
            continue
        if row.get("conclusion"):
            out.append(str(row["conclusion"]))
    return list(reversed(out))


def run_cohort(
    cfg: IntelConfig,
    *,
    today: _dt.date | None = None,
    xtdata: Any = None,
    store: Any = None,
) -> dict[str, Any]:
    """周度淘汰 cohort 批: 逐层统计 → 落池 → 落报告 → 心跳."""
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    today = today or _cn_today()
    cfg.ensure_dirs()
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.store import IntelStore

    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        dates = st.admission_dates(limit=_WINDOW_DAYS)
        window = [d for d in dates if d <= today][-_WINDOW_DAYS:]
        stat_date = today.isoformat()
        layers: list[dict[str, Any]] = []
        for layer in _LAYERS:
            stat = _layer_stats(st, layer, window, cfg, xtdata, as_of=today)
            stat["cohort_begin"] = window[0].isoformat() if window else stat_date
            stat["stat_date"] = stat_date
            prev = _prev_conclusions(st, layer, exclude_stat_date=stat_date)
            if stat.get("conclusion") == "overkill":
                # 连续 2 周错杀告警: prev 升序, 上一周 = 末元素
                stat["alarm"] = bool(prev) and prev[-1] == "overkill"
            st.upsert_cohort_stat(
                {
                    k: stat.get(k)
                    for k in (
                        "stat_date",
                        "pool_layer",
                        "cohort_begin",
                        "n_admitted",
                        "n_rejected",
                        "fwd1_admitted",
                        "fwd1_rejected",
                        "fwd5_admitted",
                        "fwd5_rejected",
                        "kill_ratio",
                        "conclusion",
                    )
                }
            )
            layers.append(stat)
        report = {
            "date": stat_date,
            "window_days": len(window),
            "window": [d.isoformat() for d in window],
            "min_events": cfg.cohort_min_events,
            "layers": layers,
        }
        cfg.report_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(cfg.report_dir / f"cohort_{today.strftime('%Y%m%d')}.json", report)
        write_heartbeat(
            "cohort",
            data_dir=cfg.data_dir,
            date=stat_date,
            layers_n=len(layers),
            alarms=sum(1 for s in layers if s.get("alarm")),
        )
        return {"batch": "cohort", "ok": True, "message": "cohort 统计落盘", "stats": report}
    finally:
        if own_store:
            st.close()


def _latest_pool_backtest(cfg: IntelConfig) -> dict[str, Any] | None:
    """最近一期池 × NT 回测报告 (SPEC 20260825 §10.4 联动); 无报告返回 None (诚实缺段).

    kill_ratio 回答「准入闸是否错杀」, 回测归因回答「池约束对策略业绩的净贡献」;
    两者协同出现在周五 layer_validate 报告, 异常同时出现时触发池参数复核
    (衔接股票池 SPEC §11.3 校准入口)。
    """
    path = cfg.data_dir.parent / "intel_replay" / "pool_backtest" / "latest.json"
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    attribution = data.get("attribution", {}) or {}
    watch = attribution.get("calibration_watch")
    if isinstance(watch, dict):
        # Z-3 收敛 (2026-08-27): 触发判定单源到 pool_backtest 的 calibration_watch,
        # 此处只投影字段, 不再自算阈值 —— 消除双实现, 并消除 config.starting_cash
        # 缺省 0.0 时阈值变 -0.0 的误触发漂移点。
        review_trigger = {
            "required": bool(watch.get("triggered")),
            "effect": watch.get("effect"),
            "threshold": watch.get("effect_threshold"),
        }
    else:
        # 收敛前的旧报告无 calibration_watch → 诚实缺段 (missing 标记, 报告层可见)
        review_trigger = {
            "required": False,
            "effect": None,
            "threshold": None,
            "missing": True,
        }
    return {
        "config": data.get("config", {}),
        "groups": data.get("groups", {}),
        "attribution": attribution,
        "review_trigger": review_trigger,
    }


def run_layer_validate(
    cfg: IntelConfig,
    *,
    today: _dt.date | None = None,
    store: Any = None,
) -> dict[str, Any]:
    """分层阶段指标周报: 聚合 admission_log/cohort/reconcile 既有产物 (SPEC §11.1)."""
    today = today or _cn_today()
    cfg.ensure_dirs()
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.store import IntelStore

    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        dates = st.admission_dates(limit=_WINDOW_DAYS)
        window = [d for d in dates if d <= today][-_WINDOW_DAYS:]
        layers: list[dict[str, Any]] = []
        for layer in _LAYERS:
            admitted, rejected = _layer_events(st, layer, window)
            total = len(admitted) + len(rejected)
            item: dict[str, Any] = {
                "pool_layer": layer,
                "pass_rate": round(len(admitted) / total, 4) if total else None,
                "n_total": total,
            }
            for row in st.cohort_rows(pool_layer=layer, limit=1):
                item["kill_ratio"] = row.get("kill_ratio")
                item["fwd1_admitted"] = row.get("fwd1_admitted")
                item["fwd5_admitted"] = row.get("fwd5_admitted")
                item["cohort_conclusion"] = row.get("conclusion")
            layers.append(item)
        acc = st.rolling_accuracy(today - _dt.timedelta(days=1), window=20)
        report = {
            "date": today.isoformat(),
            "window_days": len(window),
            "window": [d.isoformat() for d in window],
            "rolling_accuracy": None if acc < 0 else acc,
            "layers": layers,
            "pool_backtest": _latest_pool_backtest(cfg),
            "note": "样本不足的层 pass_rate/kill_ratio 为空, 禁止占位数字",
        }
        cfg.report_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(
            cfg.report_dir / f"layer_validate_{today.strftime('%Y%m%d')}.json", report
        )
        write_heartbeat("layer_validate", data_dir=cfg.data_dir, date=today)
        return {
            "batch": "layer_validate",
            "ok": True,
            "message": "分层验证周报落盘",
            "stats": report,
        }
    finally:
        if own_store:
            st.close()


def _cn_today() -> _dt.date:
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


__all__ = ["_LAYERS", "fwd_returns", "run_cohort", "run_layer_validate", "symbol_fwd_window"]
