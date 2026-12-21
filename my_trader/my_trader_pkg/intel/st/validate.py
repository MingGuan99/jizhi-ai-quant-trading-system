"""st 验证闭环批 (SPEC 20260909 v1.1 §10.1, §12 P5, 周五 17:55).

五件套「体」(2026-09-12 补齐; 审计 B04 核出「均只出状态位不出体」):
分层 cohort 前向超额 + 错杀率 / 骑乘命中率 (20 日 ≥30% 与骑乘族 T3 整段 ≥100%) /
信号命中率 (各 signal_type 前向 1/3/5 日超额) / 空仓能力对照 (若不设闸同名单收益
vs 实际空仓) / 五维 IC / 随机基线 (同日池同规模抽样) —— 全部给**真实计算值**与各自
样本数。样本不足一律 ``insufficient_sample`` 诚实标记 (§10.1: 骑乘段样本天然稀少,
影子期前 3 个月 insufficient 属正常设计); **不足样本不给占位数字**, 窗口未走完的
样本不计入。纯机械无 LLM, 报告落 st_dir/st_validate_YYYYMMDD.json。

前向收益取数 (§10.2「收盘后生效、次日 next_open 成交」; §10.1「前向 1/3/5/20 日超额」):
- 窗口口径单一权威 = :func:`my_trader_pkg.intel.cohort.symbol_fwd_window`
  (T+1 开盘 → T+N 收盘, 与 ``cohort.fwd_returns`` 同一实现), **不新增独立取数通道**
  (行情只经 xtdata ``get_market_data_ex`` 1d 只读; ``as_of`` 截断, PIT 不回看未来);
- 基准 = ``market_data_sync._INDEX_SYMBOLS`` 首元素 (上证综指, §6.4「指数红」判据同一
  采集面, 不另写字面量); 超额 = 个股同窗口收益 − 基准同窗口收益, 任一侧缺段 → 该期限
  不计入 (不占位)。

口径分歧备忘: cohort 行按 SPEC 原文取**超额** (相对基准); 五维 IC 行按 SPEC 原文取
**前向收益** (绝对); 空仓对照取**绝对收益** (「学会空仓」度量的是避开绝对亏损)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import random
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.stats import spearman
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market import trading_session
from my_trader_pkg.intel.st.kpi import mean as _mean
from my_trader_pkg.intel.st.kpi import sample_status as _samples
from my_trader_pkg.intel.st.kpi import top_kpis

logger = logging.getLogger("intel.st.validate")

# ---- 样本门槛 (§10.1 表) ----
_MIN_COHORT = 50  # 分层 cohort: 每层 ≥50 事件 (短线样本量大, 门槛高于 mt/lt)
_MIN_RIDE = 30  # 骑乘命中率: ≥30 样本
_MIN_SIGNAL = 50  # 信号命中率: 每类 ≥50 次
_MIN_IC = 50  # 五维 IC: ≥50 个日样本
_MIN_CYCLES = 3  # 空仓能力: ≥3 个完整周期

# ---- 口径枚举 ----
_LAYERS: tuple[str, ...] = ("st_scan", "st_watch", "st_core")  # §10.1「st.scan/watch/core 各层」
_STAGES_EMPTY: tuple[str, ...] = ("退潮", "冰点")  # 环境闸一票否决档 (§6.4/§8.3/§9.1)
_RIDE_PLAY = "骑乘族"  # §6.2 五型之一 (T3 整段仅骑乘族, §6.3)
_ENV_RETREAT_REASON = "env_retreat"  # review 侧环境闸留痕 reason (`_adm_reason`)
_HORIZONS: tuple[int, ...] = (1, 3, 5, 20)  # §10.1 分层 cohort 前向期限
_SIGNAL_HORIZONS: tuple[int, ...] = (1, 3, 5)  # §10.1 信号命中率期限
_RIDE_WINDOW = 20  # §10.1 骑乘命中「20 日内」
_PREOPEN_LAYER = "st_core"  # 盘前 08:30 批 (§7.3): 建仓时点 = 当日开盘, 锚点前移一个信号日
_ALL_HORIZONS: tuple[int, ...] = tuple(sorted({*_HORIZONS, *_SIGNAL_HORIZONS}))
_DIM_KEYS: tuple[str, ...] = ("emotion", "theme", "leader", "capital", "position")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _row_day(row: dict[str, Any]) -> _dt.date | None:
    """st 留痕行 → 业务日 (脏日期诚实 None, 跳过并留痕)."""
    try:
        return _dt.date.fromisoformat(str(row["biz_date"]))
    except (KeyError, ValueError):
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 脏日期跳过但留痕
        logger.debug("st 留痕行 biz_date 不可解析, 跳过: %r", row.get("biz_date"))
        return None


def _benchmark_symbol() -> str:
    """基准指数符号 (上证综指 = ``market_data_sync._INDEX_SYMBOLS`` 首元素).

    取同步批同一清单的**首元素**而非另写常量字面量: 「哪些指数被采集」的权威在
    ``market_data_sync`` (§6.4 第三条修正的数据面); 重复字面量会在清单调整时静默
    脱钩。指数必须带后缀 —— 裸码 ``000001`` 经路由是平安银行 (同号异市场)。
    """
    from my_trader_pkg.intel.market_data_sync import _INDEX_SYMBOLS

    return str(_INDEX_SYMBOLS[0])


def _spearman(xs: list[float], ys: list[float]) -> float | None:
    """Spearman 秩相关 (§10.1「各维分数 vs 前向收益 Spearman IC」).

    算法体已收敛 ``common/stats.spearman`` (RD-607, 2026-09-22 —— 与
    ``ms/validate_metrics._spearman`` 同算法不同边界契约, 对拍后收敛 core +
    ``min_pairs`` 参数化, st 侧 IC 门 = ≥3 可算)。无 scipy/numpy 依赖
    (intel 批不引重依赖)。样本 < 3 或任一侧为常数 (秩相关无定义) → None
    诚实缺段, **不以 0.0 占位** (§12 P2「负 IC 归零」是另一条验收线,
    不在本批做数值改写)。
    """
    return spearman(xs, ys, min_pairs=3)


class FetchLedger:
    """前向行情取数证据 (MS-N09, st/ms 共用): 只代理 ``get_market_data_ex`` 并逐次计数 ——
    complete=返回含 bar / missing=成功但空 (合法无行情) / failed=行情端异常 (计数后原样抛出,
    cohort 照旧按缺段吞); TypeError/AttributeError 属桩/适配器调用契约错, 另计 contract."""

    def __init__(self, xtdata: Any) -> None:
        self._xt, self.counts = xtdata, {"complete": 0, "missing": 0, "failed": 0, "contract": 0}

    def get_market_data_ex(self, *args: Any, fill_data: bool = False, **kwargs: Any) -> Any:
        try:
            data = self._xt.get_market_data_ex(*args, fill_data=fill_data, **kwargs)
        except Exception as exc:
            kind = "contract" if isinstance(exc, TypeError | AttributeError) else "failed"
            self.counts[kind] += 1
            raise
        hit = any(getattr(f, "empty", True) is False for f in (data or {}).values())
        self.counts["complete" if hit else "missing"] += 1
        return data

    @property
    def systemic(self) -> bool:
        """有行情端异常且零次取到 bar → 报告必全缺段, 与真低样本不可分 (一次成功即不判)."""
        return self.counts["failed"] > 0 and self.counts["complete"] == 0


def fetch_failure_result(path: Any, engine: str, day: _dt.date, counts: Any) -> dict[str, Any]:
    """系统性取数失败: 不写 ``path`` (旧报告字节不变, 无旧报告也不写伪「样本不足」), 只落回执."""
    receipt = path.with_name(f"fetch_failed_{path.name}")
    stats = {"path": str(path), "receipt_path": str(receipt), "fetch_status": "failed"}
    stats |= {"report_kept": path.exists(), "fetch_integrity": counts, "engine": engine}
    now = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()
    atomic_write_json(receipt, {"date": day.isoformat(), "generated_at": now, **stats})
    message = f"{engine} 前向行情取数系统性失败, 保留原报告, 回执 → {receipt}"  # run_batch 落日志
    return {"ok": False, "degraded": True, "message": message, "stats": stats}


class _FwdView:
    """前向收益/超额/路径视图 (批内缓存; 取数单一权威 = ``cohort.symbol_fwd_window``).

    ``xtdata=None`` (未接线) → 全 None 诚实缺段: 各指标按样本门槛降级
    ``insufficient_sample`` 并在 ``returns_source`` 明示不可得, 不伪造读数、不炸批。
    """

    def __init__(self, xtdata: Any, as_of: _dt.date, benchmark: str) -> None:
        self._xt = xtdata
        self._as_of = as_of
        self._benchmark = benchmark
        self._cache: dict[tuple[str, str], dict[str, float | None]] = {}
        # MS-N09: 个股/基准 (超额全依赖它) 分账; 任一系统性失败 → 只落回执, 不覆盖同日旧报告
        self.ledgers = {k: FetchLedger(xtdata) for k in ("stocks", "benchmark")}

    @property
    def available(self) -> bool:
        return self._xt is not None

    @property
    def source(self) -> str:
        return "xtdata:1d" if self._xt is not None else "unavailable"

    @property
    def benchmark(self) -> str:
        return self._benchmark

    def _window(self, sym: str, biz_date: _dt.date) -> dict[str, float | None]:
        key = (sym, biz_date.isoformat())
        if key not in self._cache:
            if self._xt is None or not sym:
                self._cache[key] = {}
            else:
                from my_trader_pkg.intel.cohort import symbol_fwd_window

                self._cache[key] = symbol_fwd_window(
                    self.ledgers["benchmark" if sym == self._benchmark else "stocks"],
                    sym,
                    biz_date,
                    horizons=_ALL_HORIZONS,
                    path_days=_RIDE_WINDOW,
                    hl_days=_RIDE_WINDOW,
                    as_of=self._as_of,
                )
        return self._cache[key]

    def stock(self, code: str, biz_date: _dt.date) -> dict[str, float | None]:
        """裸码事件窗口读数 (裸码 → 带后缀; 路由失败诚实空)."""
        key = (f"code:{code}", biz_date.isoformat())
        if key not in self._cache:
            sym = ""
            try:
                from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

                sym = route_plain_to_xt_symbol(code) or ""
            except Exception as e:
                # 非静默吞异常(棘轮 code_debt_silent_swallow): 路由失败按缺段留痕
                logger.debug("st_validate 代码后缀路由失败, 按缺段: %s %r", code, e)
            self._cache[key] = self._window(sym, biz_date)
        return self._cache[key]

    def index(self, biz_date: _dt.date) -> dict[str, float | None]:
        """基准指数窗口读数 (不路由: 指数必须带后缀, 裸码会串同号个股)."""
        return self._window(self._benchmark, biz_date)

    def excess(self, code: str, biz_date: _dt.date) -> dict[str, float | None]:
        """个股 − 基准 同窗口超额 (任一侧缺段 → 该期限 None, 不占位)."""
        stock = self.stock(code, biz_date)
        bench = self.index(biz_date)
        out: dict[str, float | None] = {}
        for horizon in _ALL_HORIZONS:
            key = f"fwd{horizon}"
            left, right = stock.get(key), bench.get(key)
            out[key] = round(left - right, 6) if left is not None and right is not None else None
        return out

    def returns(self, code: str, biz_date: _dt.date) -> dict[str, float | None]:
        """个股绝对前向收益 (空仓对照/IC 用; 口径同 ``cohort.fwd_returns``)."""
        return self.stock(code, biz_date)

    def path(self, code: str, biz_date: _dt.date) -> tuple[float | None, float | None]:
        """(窗口内最高收盘, 最低收盘) / T+1 开盘 − 1; 窗口未走完 → (None, None)."""
        window = self.stock(code, biz_date)
        return window.get(f"max_close_{_RIDE_WINDOW}"), window.get(f"min_close_{_RIDE_WINDOW}")


def _resolve_xtdata(xtdata: Any) -> Any:
    """行情源解析: 显式注入优先, 否则惰性接线 xtquant (导入失败 → None 诚实降级).

    ``None`` 语义 = 「未接线」而非「无数据」: 各指标按样本门槛降级
    ``insufficient_sample`` 并在 ``returns_source`` 明示 (批不炸, 不编造读数)。
    """
    if xtdata is not None:
        return xtdata
    try:
        from xtquant import xtdata as _xt

        return _xt
    except Exception as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 不可得按降级处理并告警
        logger.warning("st_validate 前向收益不可得 (xtquant 未接线), 各指标按样本门槛降级: %r", e)
        return None


def _window_start(biz_date: _dt.date, cfg: Any) -> _dt.date:
    """回看窗口起点 (日历日; 数值 SPEC 未定义 → 标定域初值 ``st_validate_lookback_days``)."""
    return biz_date - _dt.timedelta(days=int(cfg.st_validate_lookback_days))


def _events_in_window(
    st: Any, *, pool_layer: str, biz_date: _dt.date, cfg: Any
) -> dict[str, list[tuple[_dt.date, str]]]:
    """回看窗口内该层准入/淘汰事件两列 ({"admitted": [...], "rejected": [...]}).

    事件面单一权威 = :func:`my_trader_pkg.intel.cohort.admission_events` (同日同码
    去重 + admitted 优先 + ``until`` PIT 上界), 本函数只做窗口过滤与分列。
    """
    from my_trader_pkg.intel.cohort import admission_events

    start = _window_start(biz_date, cfg)
    out: dict[str, list[tuple[_dt.date, str]]] = {"admitted": [], "rejected": []}
    for (day, code), decision in admission_events(
        st, pool_layer=pool_layer, until=biz_date
    ).items():
        if day < start:
            continue
        out["admitted" if decision == "admitted" else "rejected"].append((day, code))
    out["admitted"].sort()
    out["rejected"].sort()
    return out


def _cohort_layered(
    st: Any,
    view: _FwdView,
    cfg: Any,
    biz_date: _dt.date,
    snap: dict[str, Any],
) -> dict[str, Any]:
    """分层 cohort「体」(§10.1 首行).

    各层 (st.scan/watch/core) admitted vs rejected 前向 1/3/5/20 日**超额** (相对
    上证基准) + **错杀率**。

    - 事件锚点 (:func:`_anchor_events`): 盘后留痕层取留痕业务日，盘前
      ``st_core`` 取发布日前一交易日，使 T+1 开盘落在发布日；
    - 错杀率 = 该层 rejected 事件中前向超额 ≥ ``cfg.st_cohort_miss_floor`` 的占比
      (「被拒但后续表现达标」); SPEC 未给数值 → 标定域初值 (config 注释 + 报告回显
      ``miss_floor``), 调参走 §10.3 参数生命周期。
    - 门槛 = 该层两侧事件各 ≥ ``_MIN_COHORT`` 且该期限两侧**已成熟**样本各 ≥ 同值
      (§10.1「每层 ≥50 事件」的保守读法: 超额/错杀率两侧各需样本 —— 只看分子侧会把
      「无人被拒」读成「零错杀」); 未达标 → 该期限 ``insufficient_sample`` 且数值 None。
    - ``core_admitted_n`` / ``core_distinct_n`` 为截至请求业务日的累计计数；
      分层块内 ``n_*`` 另受回看窗口限制。
    """
    floor = float(cfg.st_cohort_miss_floor)
    layers: dict[str, Any] = {}
    for layer in _LAYERS:
        events = _events_in_window(st, pool_layer=layer, biz_date=biz_date, cfg=cfg)
        admitted, unanchored_adm = _anchor_events(events["admitted"], layer=layer)
        rejected, unanchored_rej = _anchor_events(events["rejected"], layer=layer)
        excess: dict[str, dict[str, list[float]]] = {}
        for side, rows in (("admitted", admitted), ("rejected", rejected)):
            excess[side] = {
                f"fwd{h}": [
                    value
                    for value in (view.excess(code, day)[f"fwd{h}"] for day, code in rows)
                    if value is not None
                ]
                for h in _HORIZONS
            }
        fwd_block: dict[str, Any] = {}
        for horizon in _HORIZONS:
            key = f"fwd{horizon}"
            adm_values, rej_values = excess["admitted"][key], excess["rejected"][key]
            ready = (
                len(admitted) >= _MIN_COHORT
                and len(rejected) >= _MIN_COHORT
                and len(adm_values) >= _MIN_COHORT
                and len(rej_values) >= _MIN_COHORT
            )
            miss_n = sum(1 for value in rej_values if value >= floor)
            fwd_block[str(horizon)] = {
                "status": "ready" if ready else "insufficient_sample",
                "admitted_excess_mean": _mean(adm_values) if ready else None,
                "rejected_excess_mean": _mean(rej_values) if ready else None,
                "n_admitted_evaluable": len(adm_values),
                "n_rejected_evaluable": len(rej_values),
                # miss_n 为计数器 (始终给), miss_rate 为派生读数 (达标才给)
                "miss_n": miss_n,
                "miss_rate": round(miss_n / len(rej_values), 4) if ready else None,
            }
        block: dict[str, Any] = {
            "status": fwd_block["1"]["status"],
            "n_admitted": len(events["admitted"]),
            "n_rejected": len(events["rejected"]),
            "n_admitted_distinct": len({code for _day, code in events["admitted"]}),
            "n_rejected_distinct": len({code for _day, code in events["rejected"]}),
            "n_unanchored": unanchored_adm + unanchored_rej,
            "fwd": fwd_block,
        }
        if block["status"] != "ready":
            block["reason"] = (
                f"该层事件/成熟样本不足 (admitted {len(admitted)} / rejected {len(rejected)}, "
                f"fwd1 成熟 {len(excess['admitted']['fwd1'])} / {len(excess['rejected']['fwd1'])}"
                f" < {_MIN_COHORT}), 不结论"
            )
        layers[layer] = block
    core = layers[_PREOPEN_LAYER]
    return {
        "status": core["status"],
        "core_admitted_n": int(snap["core_admitted_n"]),  # 截至请求日累计
        "core_distinct_n": int(snap["core_admitted_distinct_codes"]),  # 防同码虚增 (§1.4)
        "lookback_days": int(cfg.st_validate_lookback_days),
        "horizons": list(_HORIZONS),
        "benchmark": view.benchmark,
        "miss_floor": floor,
        "min_events": _MIN_COHORT,
        "returns_source": view.source,
        "layers": layers,
        "note": (
            "超额 = 个股 T+1 开盘→T+N 收盘 − 上证综指同窗口 (§10.2 next_open 成交); "
            "盘后留痕层以留痕日为锚，盘前 st_core 以前一交易日为锚，入场为发布日开盘; "
            "错杀率分母 = 已成熟 rejected 样本, 分子 = 其中超额 ≥ miss_floor 者; "
            "样本单位 = 事件行 (同码跨日各计一次), distinct 计数仅留痕防虚增 (§1.4)"
        ),
    }


def _preopen_anchor(release_day: _dt.date) -> _dt.date | None:
    """返回使 T+1 开盘落在盘前发布日的权威交易日。"""
    if not trading_session.is_trading_day_strict(release_day):
        return None
    anchor = trading_session.previous_trading_day(release_day)
    if (
        anchor >= release_day
        or not trading_session.is_trading_day_strict(anchor)
        or trading_session.next_trading_day(anchor) != release_day
    ):
        return None
    return anchor


def _anchor_events(
    events: list[tuple[_dt.date, str]], *, layer: str
) -> tuple[list[tuple[_dt.date, str]], int]:
    """留痕事件 → 前向窗口锚点事件 (信号日) + 不可评估数 (诚实计数).

    - ``st_scan``/``st_watch`` 留痕在**盘后** (16:30/19:36, §7.3) → 锚点 = 留痕业务日
      (建仓 = 其次日开盘, 与 ``cohort.fwd_returns`` 窗口同源);
    - ``st_core`` 留痕在**盘前** (08:30)，建仓时点为发布日开盘。用发布日前一
      交易日作锚；日历无法确认时跳过并计数。
    """
    if layer != _PREOPEN_LAYER:
        return list(events), 0
    release_days = {day for day, _code in events}
    anchors = {day: _preopen_anchor(day) for day in release_days}
    anchored: list[tuple[_dt.date, str]] = []
    unanchored = 0
    for day, code in events:
        anchor = anchors[day]
        if anchor is None:
            unanchored += 1
            continue
        anchored.append((anchor, code))
    return anchored, unanchored


def _ride_hit(
    events: list[tuple[_dt.date, str]], view: _FwdView, gain_pct: float
) -> dict[str, Any]:
    """命中读数: 锚点窗口内路径最高收益 ≥ ``gain_pct`` 的占比 (未成熟不计, 不入分母).

    ``events`` = [(信号日, 码)]; 窗口 = 信号日 T+1 开盘 → 20 个交易日内最高收盘 / 该
    开盘 − 1。「20 日内**累计**」读作窗口内最高累计 (路径兑现口径, 与 ms 兑现率 max60
    同族) —— 骑乘段兑现是路径事件, 末日终值会漏掉「翻倍后回落」的命中。
    """
    matured = 0
    hit_n = 0
    for day, code in events:
        peak, _trough = view.path(code, day)
        if peak is None:
            continue  # 窗口未走完/取数缺段 → 不计入 (不占位)
        matured += 1
        if peak >= gain_pct / 100.0:
            hit_n += 1
    return {
        "n_events": len(events),
        "n_matured": matured,
        "hit_n": hit_n,
        "hit_rate": round(hit_n / matured, 4) if matured else None,
    }


def _ride_hit_rate(
    st: Any, view: _FwdView, cfg: Any, biz_date: _dt.date, score_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    """骑乘命中率「体」(§10.1 第二行).

    - ``core``: st_core 准入事件 → 20 日内累计 ≥ ``st_ride_hit_gain_pct`` (30%) 占比
      (锚点为发布日前一交易日，开仓用发布日开盘，§9.2);
    - ``t3_ride``: 骑乘族子集 (st_scores ``play_type='骑乘族'``) → T3 整段
      ≥ ``st_ride_t3_gain_pct`` (100%) 占比 (§6.3 三段空间: T3 翻倍口径仅骑乘族);
    - 门槛 ≥ ``_MIN_RIDE`` (§10.1) 且**按已成熟样本计** (窗口未走完不算); 不足
      ``insufficient_sample``。随机对照见 ``random_baseline`` —— §10.1 期望管理:
      判定基线 = 骑乘命中率高于随机基线, 不是绝对胜率。
    """
    core_events, unanchored = _anchor_events(
        _events_in_window(st, pool_layer=_PREOPEN_LAYER, biz_date=biz_date, cfg=cfg)["admitted"],
        layer=_PREOPEN_LAYER,
    )
    ride_events = [
        (day, str(row["code"]))
        for row in score_rows
        if str(row.get("play_type") or "") == _RIDE_PLAY and (day := _row_day(row)) is not None
    ]
    core = _ride_hit(core_events, view, float(cfg.st_ride_hit_gain_pct))
    t3 = _ride_hit(ride_events, view, float(cfg.st_ride_t3_gain_pct))
    core_status = _samples(core["n_matured"], _MIN_RIDE)
    t3_status = _samples(t3["n_matured"], _MIN_RIDE)
    return {
        "status": core_status,
        "top_kpis": top_kpis(core_events, view),
        "core": {
            **core,
            # 派生读数只在达标时给 (计数器始终在): 不足样本不给结论 (§10.1 诚实标记)
            "hit_rate": core["hit_rate"] if core_status == "ready" else None,
            "n_unanchored": unanchored,
            "gain_pct": float(cfg.st_ride_hit_gain_pct),
            "window_days": _RIDE_WINDOW,
            "anchor": "发布日前一交易日为锚，发布日开盘起 20 交易日内最高收盘",
        },
        "t3_ride": {
            **t3,
            "hit_rate": t3["hit_rate"] if t3_status == "ready" else None,
            "play_type": _RIDE_PLAY,
            "gain_pct": float(cfg.st_ride_t3_gain_pct),
            "window_days": _RIDE_WINDOW,
            "status": t3_status,
        },
        "min_samples": _MIN_RIDE,
        "returns_source": view.source,
        "note": (
            "命中 = 窗口内最高收盘相对 T+1 开盘的累计涨幅 (路径兑现); 窗口未走完 → 不计入 "
            "且不入分母; §10.1 期望管理: 骑乘段基率 ~2%, 长期 insufficient_sample 属正常"
            "设计"
        ),
    }


def _signal_hit_rate(
    st: Any,
    view: _FwdView,
    cfg: Any,
    biz_date: _dt.date,
    signal_counts: dict[str, int],
    signal_distinct: dict[str, int],
) -> dict[str, Any]:
    """信号命中率「体」(§10.1 第三行).

    st_signals 各 ``signal_type`` 的前向 1/3/5 日**超额** (相对上证基准), 门槛每类
    ≥ ``_MIN_SIGNAL`` (50) 次已成熟样本。SPEC 原文基线「华安首板回调口径与归档一基率
    表」: 该两张基线表尚未落库 (数据面无该表), 故现口径 = 指数超额; 基线表落地后经
    §10.3 参数生命周期接入对照 —— 诚实登记, 不用近似值冒充基线。

    顶层 ``status`` = **各类型均已成熟样本均达标**才 ready: 类型内统计才有意义
    (「事件总数达标」不等于每类可结论), 防 ready 被读成「已算」。
    """
    start = _window_start(biz_date, cfg)
    by_type: dict[str, list[tuple[_dt.date, str]]] = {}
    for row in st.st_signal_event_rows():
        day = _row_day(row)
        # 双边截断 (2026-09-15 增量审计 IG-1, 同文件 _empty_position 同款纪律):
        # ``day <= biz_date`` 防 --date 回放历史日时未来事件行灌进 n_events
        # (数值面已被 view 的 as_of 截断保护, 计数面此前漏防)。
        if day is None or day < start or day > biz_date:
            continue
        by_type.setdefault(str(row["signal_type"]), []).append((day, str(row["code"])))
    blocks: dict[str, Any] = {}
    for signal_type in sorted(by_type):
        events = sorted(by_type[signal_type])
        fwd_block: dict[str, Any] = {}
        type_status = True
        for horizon in _SIGNAL_HORIZONS:
            key = f"fwd{horizon}"
            values = [
                value
                for value in (view.excess(code, day)[key] for day, code in events)
                if value is not None
            ]
            ready = len(values) >= _MIN_SIGNAL
            type_status = type_status and ready
            fwd_block[str(horizon)] = {
                "status": "ready" if ready else "insufficient_sample",
                "excess_mean": _mean(values) if ready else None,
                "n_evaluable": len(values),
            }
        blocks[signal_type] = {
            "status": "ready" if type_status else "insufficient_sample",
            "n_events": len(events),
            "n_events_distinct": len({code for _day, code in events}),
            "fwd": fwd_block,
        }
    for signal_type, count in signal_counts.items():
        blocks.setdefault(
            str(signal_type),
            {
                "status": "insufficient_sample",
                "n_events": 0,
                "n_events_distinct": 0,
                "fwd": {},
                "reason": f"回看窗口内无事件 (截至请求日累计 {int(count)}), 不结论",
            },
        )
    # 顶层 ready = 截至请求日的每一信号类型都在回看窗口内达标 (「事件总数达标」≠每类
    # 可结论)。by_type 为空 (窗口内零事件) 时恒不 ready —— 防 all_ready 初始化
    # True 的空循环真空真值 (2026-09-13 24h 审计 RE-2 实测)。
    covered = bool(by_type) and all(
        blocks.get(str(signal_type), {}).get("status") == "ready" for signal_type in signal_counts
    )
    return {
        "status": "ready" if covered else "insufficient_sample",
        "counts": signal_counts,
        "distinct_codes": signal_distinct,
        "horizons": list(_SIGNAL_HORIZONS),
        "min_samples": _MIN_SIGNAL,
        "returns_source": view.source,
        "by_type": blocks,
        "note": (
            "超额 = 个股 T+1 开盘→T+N 收盘 − 上证综指同窗口; SPEC 原文基线 (华安首板回调 "
            "口径 / 归档一基率表) 未落库 → 现口径为指数超额, 基线表落地后接 §10.3 生命周期"
        ),
    }


def _five_dim_ic(
    view: _FwdView,
    cfg: Any,
    biz_date: _dt.date,
    score_rows: list[dict[str, Any]],
    score_n: int,
    score_distinct: int,
) -> dict[str, Any]:
    """五维 IC「体」(§10.1 第四行): 各维分数 (与总分) vs 前向 1/5/20 日收益 Spearman IC.

    - 样本 = 回看窗口内 st_scores 事件中该维分数与对应期限收益**同时可得**的配对;
    - 门槛 = ≥ ``_MIN_IC`` (50) 个**日样本** (SPEC 原文「≥50 个日样本」): 只数 distinct
      评分日 → 影子期不满 50 个评分日时 ``insufficient_sample`` 属正常设计;
    - 常数维 (窗口内分数全同) → ``ic`` None 诚实缺段 (秩相关无定义, 不以 0.0 占位);
    - ``status`` 为**全维全期限**均达标才 ready (部分达标由 ``blocks_ready`` 计数可见)。
    """
    start = _window_start(biz_date, cfg)
    rows = [
        (day, str(row["code"]), row)
        for row in score_rows
        # 双边截断 (IG-1): 上界防回放历史日时未来评分行计入窗口样本
        if (day := _row_day(row)) is not None and start <= day <= biz_date
    ]
    columns: dict[str, Any] = {}
    blocks_ready = 0
    blocks_total = 0
    for dim in (*_DIM_KEYS, "total"):
        column = "total_score" if dim == "total" else f"dim_{dim}"
        samples = [
            (day, code, float(row[column]))
            for day, code, row in rows
            if _is_number(row.get(column))
        ]
        fwd_block: dict[str, Any] = {}
        for horizon in _HORIZONS:
            key = f"fwd{horizon}"
            pairs: list[tuple[float, float]] = []
            days: set[_dt.date] = set()
            for day, code, value in samples:
                # ``.get`` 而非下标: 未接线（``_xt is None``）或裸码路由失败时
                # ``_window`` 返回**空字典**（空哨兵 = 「未接线」非「无数据」），
                # 下标会抛 KeyError 炸穿整批（本类 docstring 承诺「不炸批」）。
                # 2026-09-13 24h 审计: 同类的 ``excess``/``path`` 早已用 ``.get``,
                # 只有本条与 ``_empty_position`` 漏改。
                target = view.returns(code, day).get(key)
                if target is None:
                    continue
                pairs.append((value, target))
                days.add(day)
            ready = len(days) >= _MIN_IC
            blocks_total += 1
            blocks_ready += 1 if ready else 0
            ic = (
                _spearman([value for value, _t in pairs], [target for _v, target in pairs])
                if ready
                else None
            )
            entry: dict[str, Any] = {
                "status": "ready" if ready else "insufficient_sample",
                "ic": ic,
                "n_days": len(days),
                "n_pairs": len(pairs),
            }
            if ready and ic is None:
                # 秩相关无定义 (该维窗口内分数为常数): 样本达标但读数不可算, 如实点名
                entry["reason"] = "该维窗口内分数为常数 (秩相关无定义), 不产结论"
            fwd_block[str(horizon)] = entry
        columns[dim] = fwd_block
    return {
        "status": "ready" if blocks_ready == blocks_total else "insufficient_sample",
        "score_rows": score_n,  # 截至请求日累计
        "score_distinct_codes": score_distinct,  # 既有契约 (§1.4)
        "score_rows_in_window": len(rows),
        "horizons": list(_HORIZONS),
        "min_days": _MIN_IC,
        "blocks_ready": blocks_ready,
        "blocks_total": blocks_total,
        "returns_source": view.source,
        "dims": columns,
        "note": (
            "IC = 该维分数与「T+1 开盘→T+N 收盘」**绝对**收益的 Spearman 秩相关 (§10.1 原文 "
            "「vs 前向收益」; 与 cohort 行的超额口径刻意不同); 日样本 = distinct 评分日"
        ),
    }


def _random_baseline(
    st: Any, view: _FwdView, cfg: Any, biz_date: _dt.date, score_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    """随机基线「体」(§10.1 末行): 同日池内随机抽样同规模对照.

    - 池 = 该日 ``st_scores`` 候选码全集 (当日「涨停池」的落库读数);
    - 抽样 = 每个 admitted 事件在该事件当日池内均匀随机取 1 码 (同规模 = 一一对应),
      种子 = ``cfg.st_random_seed`` 固定 → 报告留痕 ``seed``, 同输入重跑可复现;
    - **同事件配对** (2026-12-03 审计 S-5): 同一事件在随机码/事件码两侧同期限都可得
      才入样本 (任一侧缺段整体不入, 同模块顶部纪律); 两侧样本恒等, delta 才可解释。
    - 对照 = 池内抽样超额均值 与 同批 admitted 事件超额均值之差 (池内选择性净贡献);
    - 当日池缺失 → 该事件不入样本并计 ``universe_missing`` (诚实缺段, 不以他日池代填);
    - 门槛 = 同 cohort 门槛 (§10.1) 两侧各 ≥ ``_MIN_COHORT``, 不足 ``insufficient_sample``。
    """
    seed = int(cfg.st_random_seed)
    pool_by_day: dict[_dt.date, list[str]] = {}
    for row in score_rows:
        day = _row_day(row)
        if day is None:
            continue
        pool_by_day.setdefault(day, []).append(str(row["code"]))
    layers: dict[str, Any] = {}
    for layer in _LAYERS:
        events, unanchored = _anchor_events(
            _events_in_window(st, pool_layer=layer, biz_date=biz_date, cfg=cfg)["admitted"],
            layer=layer,
        )
        rng = random.Random(seed)
        missing = 0
        random_values: dict[str, list[float]] = {f"fwd{h}": [] for h in _HORIZONS}
        pool_values: dict[str, list[float]] = {f"fwd{h}": [] for h in _HORIZONS}
        for day, code in events:
            same_day_pool = sorted(pool_by_day.get(day) or [])
            if not same_day_pool:
                missing += 1
                continue
            picked = rng.choice(same_day_pool)
            picked_excess = view.excess(picked, day)
            event_excess = view.excess(code, day)
            for horizon in _HORIZONS:
                key = f"fwd{horizon}"
                picked_value = picked_excess[key]
                event_value = event_excess[key]
                # 同事件配对 (审计 S-5): 两侧缺一则整体不入, 禁各自累计。
                if picked_value is not None and event_value is not None:
                    random_values[key].append(picked_value)
                    pool_values[key].append(event_value)
        fwd_block: dict[str, Any] = {}
        for horizon in _HORIZONS:
            key = f"fwd{horizon}"
            n_paired = len(random_values[key])  # 配对后两侧等长 (同一事件集)
            random_mean = _mean(random_values[key])
            pool_mean = _mean(pool_values[key])
            ready = len(events) >= _MIN_COHORT and n_paired >= _MIN_COHORT
            fwd_block[str(horizon)] = {
                "status": "ready" if ready else "insufficient_sample",
                "random_excess_mean": random_mean if ready else None,
                "pool_excess_mean": pool_mean if ready else None,
                "delta_excess": (
                    round(pool_mean - random_mean, 6)
                    if ready and random_mean is not None and pool_mean is not None
                    else None
                ),
                "n_paired_evaluable": n_paired,
                "n_random_evaluable": len(random_values[key]),
                "n_pool_evaluable": len(pool_values[key]),
            }
        layers[layer] = {
            "status": fwd_block["1"]["status"],
            "n_events": len(events),
            "n_unanchored": unanchored,
            "universe_missing": missing,
            "seed": seed,
            "fwd": fwd_block,
        }
    return {
        "status": (
            "ready"
            if any(layer["status"] == "ready" for layer in layers.values())
            else "insufficient_sample"
        ),
        "seed": seed,
        "min_samples": _MIN_COHORT,
        "returns_source": view.source,
        "layers": layers,
        "note": (
            "同日池内随机抽样同规模对照 (§10.1); 池 = 该事件**锚点日**的 st_scores 候选全集 "
            "(st_core 锚点 = 信号日, 与 cohort 行同源); seed 固定 → 可复现; delta_excess > 0 = "
            "池内选择性相对随机抽样的净贡献"
        ),
    }


def _ebb_cycles(env_rows: list[dict[str, Any]]) -> int:
    """已**完成**的退潮/冰点连续段数 = SPEC §10.1「完整周期」的机械读数.

    段 = 日期升序上连续的退潮/冰点档 env 行; 段后出现非空仓档 → 计 1 个完整周期;
    末尾仍在进行中的段不计 (未完成); 段内缺 env 行不加桥 (交易日历缺口不推断, 诚实少计)。
    """
    cycles = 0
    in_run = False
    for row in env_rows:
        if str(row.get("stage") or "") in _STAGES_EMPTY:
            in_run = True
        elif in_run:
            cycles += 1
            in_run = False
    return cycles


def _empty_position(
    st: Any, view: _FwdView, cfg: Any, biz_date: _dt.date, snap: dict[str, Any]
) -> dict[str, Any]:
    """空仓能力「体」(§10.1 空仓行 + §9.1「空仓也是输出」).

    - ``ebb_env_days`` / ``ebb_core_admitted``: 既有契约 (``st_validation_snapshot``
      计数形态: 退潮/冰点 env 行数 / 配对档为空仓档的 st_core 准入数);
    - ``gate_env_dates``: 闸触发档日期 (**退潮/冰点 env 行本身** = 闸判据的落库面;
      受影响批次 = 其次日盘前 ``st_core``, 故不以 st_core 留痕反推 —— 环境闸档当日
      ``portfolio_suggest`` 直接返回空清单, st_core 无准入行, 反推会漏掉全部闸触发日);
    - **若不设闸同名单** = 闸触发档当日 st_watch 留痕中 ``reason='env_retreat'`` 的候选项
      (review 侧环境闸否决面 —— 不设闸时本会被 core 消费的同名单); 取其 T+1 开盘 →
      T+N 收盘的**绝对**收益作为反事实 (不设闸即次日开盘建仓, §9.2), 与实际空仓
      (收益 0, 未参与) 对照: ``delta_fwdN`` = 0 − 反事实 (> 0 = 空仓避损成立);
    - ``ebb_cycles_completed`` = §10.1「≥3 个完整周期」的机械读数; 状态位 = 周期数
      ≥ ``_MIN_CYCLES`` **且**有可用对照样本 (无对照样本时「空仓正确」无证据, 不出 ready);
      派生读数 (均值/差值) 只在状态位 ready 时给, 计数器 ``n_*`` 始终给。

    诚实边界: review 侧 ``_adm_reason`` 只对**退潮**档记 ``env_retreat`` (冰点档走第一签
    fit 面), 故冰点档触发日的对照样本可能为空 —— 如实上报 ``counterfactual.n_events``,
    不以其它档/名单代填。
    """
    # 2026-09-13 24h 审计: 事件面一律**双边截断** —— 原实现只有下界
    # (``day < start``), 缺上界 ⇒ ``--batch st_validate --date <过去日>`` 回放时
    # 业务日**之后**的 env 行会进「闸触发日清单」与「完整周期数」, 状态位可被
    # 未来周期顶成 ready, 而叙事仍以业务日为准。同文件事件面已有同款纪律
    # (``admission_rows(..., until=biz_date)`` / ``symbol_fwd_window(..., as_of=)``)。
    env_rows_all = st.st_env_rows()
    start = _window_start(biz_date, cfg)
    env_rows: list[dict[str, Any]] = []
    ebb_env_dates: set[str] = set()
    for row in env_rows_all:
        day = _row_day(row)
        if day is None or day < start or day > biz_date:
            continue
        env_rows.append(row)
        if str(row.get("stage") or "") in _STAGES_EMPTY:
            ebb_env_dates.add(day.isoformat())
    counterfactual = sorted(
        {
            (str(row["biz_date"]), str(row["code"]))
            for row in st.admission_rows(pool_layer="st_watch")
            if str(row.get("reason") or "") == _ENV_RETREAT_REASON
            and str(row["biz_date"]) in ebb_env_dates
        }
    )
    block: dict[str, Any] = {
        "ebb_env_days": int(snap["ebb_env_n"]),
        "ebb_core_admitted": int(snap["ebb_admitted_n"]),
        "gate_env_dates": sorted(ebb_env_dates),
        "gate_env_days_n": len(ebb_env_dates),
        "ebb_cycles_completed": _ebb_cycles(env_rows),
        "cycles_needed": _MIN_CYCLES,
        "counterfactual": {
            "source": f"st_watch:{_ENV_RETREAT_REASON}",
            "n_events": len(counterfactual),
            "n_codes": len({code for _day, code in counterfactual}),
        },
        "returns_source": view.source,
        "note": (
            "退潮/冰点日 core 应空 (§9.1 空仓也是输出); 配对 = 各准入业务日之前最近一期 "
            "env (st_core 实际消费档, 非同日落库档); 反事实名单取 watch 侧环境闸留痕, "
            "实际空仓收益 = 0 (未参与)"
        ),
    }
    matured = 0
    for horizon in _HORIZONS:
        key = f"fwd{horizon}"
        values = [
            value
            for value in (
                # ``.get``: 见 ``_five_dim_ic`` 同款说明（空哨兵下标会炸批）
                view.returns(code, _dt.date.fromisoformat(day)).get(key)
                for day, code in counterfactual
            )
            if value is not None
        ]
        hypothetical = _mean(values)
        matured = max(matured, len(values))
        block["counterfactual"][f"n_evaluable_fwd{horizon}"] = len(values)
        block["counterfactual"][f"hypothetical_fwd{horizon}_mean"] = hypothetical
        block["counterfactual"][f"actual_fwd{horizon}_mean"] = 0.0 if values else None
        block["counterfactual"][f"delta_fwd{horizon}"] = (
            round(-hypothetical, 6) if hypothetical is not None else None
        )
    cycles_ready = block["ebb_cycles_completed"] >= _MIN_CYCLES
    block["status"] = "ready" if (cycles_ready and matured >= 1) else "insufficient_sample"
    if block["status"] != "ready":
        # 派生读数只在达标时给 (计数器 n_* 始终在): 周期未走完/无对照样本 = 不出结论
        for horizon in _HORIZONS:
            block["counterfactual"][f"hypothetical_fwd{horizon}_mean"] = None
            block["counterfactual"][f"actual_fwd{horizon}_mean"] = None
            block["counterfactual"][f"delta_fwd{horizon}"] = None
        block["reason"] = (
            f"未走完 {_MIN_CYCLES} 个完整周期 (已完成 {block['ebb_cycles_completed']} 段), 不结论"
            if not cycles_ready
            else "闸触发日无可用『若不设闸同名单』前向样本 (env_retreat 留痕缺), 不结论"
        )
    return block


def _exit_gates(snap: dict[str, Any]) -> dict[str, Any]:
    """四闸退出质量 (§8.3/§15 组合风控): 各 exit_reason 触发计数.

    ``by_reason`` = 准入留痕聚合 (只增权威源); ``by_reason_live_table`` =
    ``st_pool_entries`` 现表口径 (再入即被抹, 仅作当日对照)。历史日的现表指标为 None。
    误杀率对照 (board_fail 后 5 日再涨停比例) 需退出事件级前向样本 ——
    ``st_pool_entries.exited_at`` 现表口径被再入抹除 (只增源无 exit_reason 关联),
    故本批**不产出**该读数 (诚实缺段, 待留痕面补齐后接入; 不用现表近似冒充)。
    """
    return {
        "by_reason": snap["gate_counts"],
        "by_reason_live_table": snap["exit_counts"],
        "profit_surge_reduce_n": snap["reduce_n"],  # §1.8 降档旁路 (减仓非清仓)
        "note": (
            "T+1 语义: 买入日信号只记录 (pending), 最早 T+2 执行; "
            "by_reason 走 pool_admission_log (只增), by_reason_live_table "
            "走可变现表 (再入清空退出字段, 仅作对照); profit_surge 降档 "
            "≥50% 非整仓退出, 计数走 payload 幂等标记 (§1.8); "
            "历史日无可回放的现表版本, 退出对照和降档计数为未知 (null); "
            "四闸误杀率需退出事件级前向样本 (只增源无 exit_reason 关联) → 本批缺段"
        ),
    }


def run_st_validate(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    xtdata: Any = None,
) -> dict[str, Any]:
    """st_validate 周批: 五件套「体」计算 (样本不足 ``insufficient_sample`` 诚实)."""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore

    now = now_cn()
    biz_date = business_day(today, now=now)
    current_day = business_day(now=now)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        # B07/C 轨 2026-09-12: 统计面收敛到 store 只读访问器（原 8 处裸 SQL 打
        # _conn）。口径注释随迁至 ``IntelStore.st_validation_snapshot``。
        snap = st.st_validation_snapshot(as_of=biz_date, include_live_table=biz_date == current_day)
        score_n = snap["score_n"]
        score_distinct = snap["score_distinct_codes"]
        env_n = snap["env_n"]
        core_n = snap["core_admitted_n"]
        core_distinct_n = snap["core_admitted_distinct_codes"]
        # 信号计数走 store 方法 (B07 收敛)；distinct 标的计数为 §1.4 样本单位留痕
        signal_counts = st.st_signals_counts_by_type(as_of=biz_date)
        signal_distinct = st.st_signals_distinct_codes_by_type(as_of=biz_date)
        view = _FwdView(_resolve_xtdata(xtdata), biz_date, _benchmark_symbol())
        score_rows = st.st_score_rows_all(as_of=biz_date)
        metrics: dict[str, Any] = {
            "cohort_layered": _cohort_layered(st, view, cfg, biz_date, snap),
            "ride_hit_rate": _ride_hit_rate(st, view, cfg, biz_date, score_rows),
            "signal_hit_rate": _signal_hit_rate(
                st, view, cfg, biz_date, signal_counts, signal_distinct
            ),
            "five_dim_ic": _five_dim_ic(view, cfg, biz_date, score_rows, score_n, score_distinct),
            "empty_position": _empty_position(st, view, cfg, biz_date, snap),
            "random_baseline": _random_baseline(st, view, cfg, biz_date, score_rows),
            "exit_gates": _exit_gates(snap),
        }
        integrity = {k: dict(v.counts) for k, v in view.ledgers.items()}
        report: dict[str, Any] = {
            "date": biz_date.isoformat(),
            "honest_note": (
                "影子期样本不足一律 insufficient_sample (§10.1 诚实标记); "
                "样本单位 = 事件行 (评分/信号/env/准入行主键即事件), "
                "distinct 标的计数仅留痕防「同码反复入场虚增样本」误读 (§1.4)"
            ),
            "metrics": metrics,
            "totals": {
                "score_rows": score_n,
                "env_rows": env_n,
                "returns_source": view.source,
                "fetch_integrity": integrity,  # complete/missing/failed: 「不足」可追溯到取数
                "metrics_ready": sum(1 for m in metrics.values() if m.get("status") == "ready"),
                "metrics_n": len(metrics),
            },
        }
        cfg.st_dir.mkdir(parents=True, exist_ok=True)
        path = cfg.st_dir / f"st_validate_{biz_date.strftime('%Y%m%d')}.json"
        if any(ledger.systemic for ledger in view.ledgers.values()):
            return fetch_failure_result(path, "st.validate", biz_date, integrity)
        atomic_write_json(
            path,
            {
                "date": biz_date.isoformat(),
                "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                "meta": {"engine": "st.validate", "llm_enabled": False},
                "report": report,
            },
        )
        # 债-36/债-54 (2026-09-14): degraded 曾硬编码 False、后误取不存在的 report["layers"]
        # (恒 False 假修) → watchdog 告警通路死; 现取 metrics.cohort_layered.layers 真实路径,
        # 盘前核心层存在且全 insufficient → degraded=True (样本不足是「无法结论」非「结论健康」)。
        _layers = (report.get("metrics", {}).get("cohort_layered", {}) or {}).get("layers", {})
        _core = _layers.get(_PREOPEN_LAYER, {})
        degraded = bool(_core) and str(_core.get("status") or "") == "insufficient_sample"
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"st_validate 完成: 评分 {score_n} 行 / 环境 {env_n} 日, "
                f"体指标就绪 {report['totals']['metrics_ready']}/{len(metrics)} "
                f"(前向收益 {view.source}) → {path}"
            ),
            "stats": {
                "score_rows": score_n,
                "env_rows": env_n,
                "core_admitted_n": core_n,
                "signal_counts": signal_counts,
                "path": str(path),
                "returns_source": view.source,
                "fetch_integrity": integrity,
                "metric_status": {name: block.get("status") for name, block in metrics.items()},
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["FetchLedger", "fetch_failure_result", "run_st_validate"]
