"""流动性风险监控模块

对投资组合的流动性风险进行实时监控和事前评估，防止因流动性不足
导致的大幅滑点或无法平仓风险.

核心功能：
  - Amihud 非流动性比率：|r_t| / (volume_t * price_t)，衡量价格冲击
  - 日均换手率监控：成交额 / 流通市值，衡量市场活跃度
  - 买卖价差监控：ask - bid / mid，衡量即时流动性
  - 流动性覆盖率（LCR）：高流动性资产 / 净流出，监管指标
  - 平仓压力测试：估算 N 日内清仓的冲击成本
  - 事前拦截：开仓前评估标的流动性是否充足

P02 收敛 (2026-05-07): 新增 ``check()`` 返回 ``GuardResult``，与风控守卫体系统一.

第八轮 G2 转交修复 (2026-09-06): ① 日均量语义 —— 原为采样间隔增量均值
(随采样率漂移), 改交易日桶(完整日取均值, 冷启动退化当日累计, 偏保守);
② 陈旧闸 ``max_staleness_sec``(默认 300s, 超龄 fail-closed 拒单);
③ ``updated_at`` 改真实喂数时刻(CN_TZ aware), 不伪造新鲜度。

D-01 收敛 (2026-05-09 Phase 1): 删除独立 ``_positions: dict[str, float]`` 缓存,
仓位市值统一从 ``PositionStore`` × ``MarketDataView`` 实时计算.
``_position_metadata`` 仅保留每标的元数据 (is_liquid 标记).
迁移模式与 ``ComplianceLimitManager`` 一致, 测试用 ``_stage_positions`` helper
通过 monkeypatch ``_compute_*_unlocked`` 隔离 PositionStore + MDV 依赖.

D-12 收敛 (2026-05-09): 继承 ``common.abstract_guard.AbstractGuard``, 统一
风控守卫基类。``self._lock`` 改用基类提供的 RLock (重入安全), ``self._audit``
方法改名为 ``self._record_audit`` 避免与基类 ``_audit`` 冲突。``_do_check``
直接委托现有 ``check_can_open`` + ``LiquidityCheckResult.to_guard_result``。

与 NT 的集成：
  - NT OrderBook 提供买卖价差数据 🟢
  - NT QuoteTick 提供最新报价 🟢
  - NT TradeTick 提供成交数据 🟢
  - Amihud/换手率/LCR 计算逻辑自研 🔴

与现有风控体系的关系：
  - Layer 2.9 — 流动性风险监控 : 本模块

使用方式
--------
::

    from liquidity_risk_monitor import LiquidityRiskMonitor

    monitor = LiquidityRiskMonitor()

    # 更新行情数据
    monitor.update_quote("600000.SH", bid=10.00, ask=10.02, last=10.01, volume=5000000)
    monitor.update_trade("600000.SH", price=10.01, volume=1000)

    # 事前检查 (新接口)
    result = monitor.check(inst_id="600000.SH", mv=500000)
    if not result.allowed:
        print(f"流动性不足: {result.reason}")

    # 向后兼容接口
    result = monitor.check_can_open("600000.SH", market_value=500000)
    if not result.allowed:
        print(f"流动性不足: {result.violations}")

    # 获取流动性指标
    metrics = monitor.get_metrics("600000.SH")
    print(f"Amihud={metrics.amihud_ratio:.6f} Spread={metrics.spread_bps:.1f}bps")
"""

from __future__ import annotations

import logging
import math
import time
from datetime import datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.audit import InMemoryAuditLog
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.risk.liquidity_impact import impact_bps_sqrt  # 大文件清偿再导出 (入口不变)

logger = logging.getLogger("hx.liquidity_risk")


def _now_ts() -> float:
    # 当前墙钟秒(测试 monkeypatch 陈旧闸/日切的注入点)。
    return time.time()


def _today_key() -> str:
    """当前交易日键（CN 日历日 isoformat; A 股单日盘, CN_TZ 即交易日）。"""
    return datetime.now(tz=CN_TZ).date().isoformat()


# ---------------------------------------------------------------------------
# 类型/结果/内部状态: 兼容再导出 (2026-09-13 大文件拆分, 权威迁至 liquidity_risk_types)
# ---------------------------------------------------------------------------
# 公共 API 保持: 拆分前这些定义在本模块, 消费方 (订单校验 / 引擎装配 / 测试) 与既有
# 导入路径不迁移即续用 (同一类对象, 非双实现)。F401 已全局豁免。
from my_trader_pkg.risk.liquidity_risk_types import (
    LiquidationStressResult,
    LiquidityCheckResult,
    LiquidityRiskMetrics,
    LiquiditySnapshot,
    _InstrumentLiquidityState,
)


class LiquidityRiskMonitor(AbstractGuard):
    """流动性风险监控器.

    D-12 收敛 (2026-05-09): 继承 AbstractGuard, ``_lock`` / ``_cfg`` /
    ``_logger`` 由基类提供。

    Parameters
    ----------
    min_daily_volume : float
        最低日均成交量（股）.低于此值的标的视为流动性不足.
    max_spread_bps : float
        最大允许买卖价差（bps）.超过此值视为流动性差.
    max_amihud : float
        最大 Amihud 非流动性比率.
    max_impact_bps : float
        最大允许预估冲击成本（bps）.
    lcr_min : float
        最低流动性覆盖率（LCR）.
    window : int
        滚动窗口天数.
    """

    _guard_name: str = "LiquidityRisk"

    def __init__(
        self,
        *,
        min_daily_volume: float | None = None,
        max_spread_bps: float | None = None,
        max_amihud: float | None = None,
        max_impact_bps: float | None = None,
        lcr_min: float | None = None,
        window: int = 20,
    ) -> None:
        super().__init__()
        self._states: dict[str, _InstrumentLiquidityState] = {}
        # D-01 收敛 (2026-05-09): _positions: dict[str, float] 已删除.
        # 仓位市值现从 PositionStore × MarketDataView 实时计算
        # (``_compute_position_mv_unlocked`` / ``_compute_total_value_unlocked``).
        # 此处仅保留每标的 is_liquid 元数据 (PositionStore 不存这一信息).
        self._position_metadata: dict[str, dict[str, Any]] = {}
        self._window = window
        self._audit_store = InMemoryAuditLog()
        self._audit_log = self._audit_store
        # 审计 2026-09-13 (MS-A-10): LCR 市值链非有限值节流告警时间戳
        # （每 300s 至多一条，防周期快照刷屏）。
        self._lcr_warn_ts: float = 0.0
        # J3-02 (J3 初筛 2026-09-22): 「有持仓但总市值≤0」(全缺价) 节流告警
        # 时间戳（与 _lcr_warn_ts 分开，两类病因互不挤占告警窗口）。
        self._lcr_nopos_warn_ts: float = 0.0

        # D-01: PositionStore 单例 (NT Portfolio 的高性能只读镜像).
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        self._store = get_position_store()

        # 2026-05-07 (F-07 第一阶段): 从 os.environ 直读迁移到 ConfigManager,
        # 支持运行时热更新; 显式 ctor 入参仍优先(用于测试或显式覆盖).
        # D-12: ConfigManager 复用基类 self._cfg.
        self._min_daily_volume = (
            min_daily_volume
            if min_daily_volume is not None
            else self._cfg.get_float("risk.liquidity.min_daily_volume", 100_000.0)
        )
        self._max_spread_bps = (
            max_spread_bps
            if max_spread_bps is not None
            else self._cfg.get_float("risk.liquidity.max_spread_bps", 200.0)
        )
        self._max_amihud = (
            max_amihud
            if max_amihud is not None
            else self._cfg.get_float("risk.liquidity.max_amihud", 0.01)
        )
        self._max_impact_bps = (
            max_impact_bps
            if max_impact_bps is not None
            else self._cfg.get_float("risk.liquidity.max_impact_bps", 50.0)
        )
        self._lcr_min = (
            lcr_min if lcr_min is not None else self._cfg.get_float("risk.liquidity.lcr_min", 1.0)
        )
        self._max_staleness_sec = self._cfg.get_float("risk.liquidity.max_staleness_sec", 300.0)

        self._logger.info(
            "LiquidityRiskMonitor 已就绪 | min_vol=%.0f max_spread=%.0fbps "
            "max_amihud=%.4f max_impact=%.0fbps lcr_min=%.1f",
            self._min_daily_volume,
            self._max_spread_bps,
            self._max_amihud,
            self._max_impact_bps,
            self._lcr_min,
        )

    def update_quote(
        self,
        instrument_id: str,
        *,
        bid: float,
        ask: float,
        last: float,
        volume: float,
    ) -> None:
        """更新行情数据（来自 NT QuoteTick）.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        bid : float
            买一价.
        ask : float
            卖一价.
        last : float
            最新价.
        volume : float
            当日累计成交量.
        """
        # K-P1-4: 拒绝 NaN/Inf 输入，防止污染后续计算
        for name, val in (("bid", bid), ("ask", ask), ("last", last), ("volume", volume)):
            if not math.isfinite(val):
                self._logger.warning(
                    "update_quote 收到非有限值 %s=%s (instrument_id=%s), 跳过",
                    name,
                    val,
                    instrument_id,
                )
                return
        with self._lock:
            state = self._get_state(instrument_id)

            if state.last_price > 0 and last > 0:
                ret = (last - state.last_price) / state.last_price
                state.returns.append(ret)
                # R-P1-2 修复: 更新 volumes/turnovers, 使 amihud_ratio 不再恒为 0
                delta_vol = volume - state.last_volume if volume >= state.last_volume else volume
                delta_vol = max(delta_vol, 0)
                state.volumes.append(delta_vol)
                state.turnovers.append(delta_vol * last)
                # G2 语义修复: 增量同时进当日桶(完整日均值, 冷启动退化当日累计)。
                state.rollover_day(_today_key())
                state.day_volume += delta_vol
                state.day_turnover += delta_vol * last

            state.last_price = last
            state.last_volume = volume
            state.last_update_ts = _now_ts()

            if bid > 0 and ask > 0:
                mid = (bid + ask) / 2.0
                spread = (ask - bid) / mid if mid > 0 else 0.0
                state.spreads.append(spread)
                state.mid_prices.append(mid)
                state.bid_prices.append(bid)
                state.ask_prices.append(ask)

    def update_trade(
        self,
        instrument_id: str,
        *,
        price: float,
        volume: float,
    ) -> None:
        """更新成交数据（来自 NT TradeTick）.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        price : float
            成交价.
        volume : float
            成交量.
        """
        # K-P1-4: 拒绝 NaN/Inf 输入，防止污染后续计算
        for name, val in (("price", price), ("volume", volume)):
            if not math.isfinite(val):
                self._logger.warning(
                    "update_trade 收到非有限值 %s=%s (instrument_id=%s), 跳过",
                    name,
                    val,
                    instrument_id,
                )
                return
        with self._lock:
            state = self._get_state(instrument_id)
            state.last_price = price
            state.last_volume += volume
            # TradeTick 成交量为逐笔增量, 直接进当日桶。
            state.rollover_day(_today_key())
            state.day_volume += volume
            state.day_turnover += volume * price
            state.last_update_ts = _now_ts()

    def update_daily_summary(
        self,
        instrument_id: str,
        *,
        daily_volume: float,
        daily_turnover: float,
        daily_return: float,
    ) -> None:
        """更新日频汇总数据.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        daily_volume : float
            日成交量.
        daily_turnover : float
            日成交额.
        daily_return : float
            日收益率.
        """
        # 第八轮 G2 修复: 非有限喂数直接拒收。NaN 进入 volumes 后均值=NaN，
        # 五道闸的 NaN 比较语义（NaN<min 恒 False）全被静默放行（fail-open）。
        if not (
            math.isfinite(daily_volume)
            and math.isfinite(daily_turnover)
            and math.isfinite(daily_return)
        ):
            logger.warning(
                "update_daily_summary 拒绝非有限喂数: instrument=%s volume=%r turnover=%r ret=%r",
                instrument_id,
                daily_volume,
                daily_turnover,
                daily_return,
            )
            return
        with self._lock:
            state = self._get_state(instrument_id)
            state.volumes.append(daily_volume)
            state.turnovers.append(daily_turnover)
            state.returns.append(daily_return)
            # G2 语义修复: 日频汇总即完整交易日粒度, 直接归档。
            state.daily_volumes.append(daily_volume)
            state.daily_turnovers.append(daily_turnover)
            state.last_update_ts = _now_ts()

    def update_position(
        self,
        instrument_id: str,
        market_value: float,
        *,
        is_liquid: bool = True,
    ) -> None:
        """更新持仓元数据.

        D-01 收敛 (2026-05-09): ``market_value`` 参数现已**忽略** ——
        市值来源唯一指向 ``PositionStore`` × ``MarketDataView``.
        本函数仅更新 ``is_liquid`` 元数据 (PositionStore 不存此信息).
        market_value <= 0 视为"删除元数据"信号 (与 PositionStore 中
        本标的退仓后的清理一致).

        Parameters
        ----------
        instrument_id : str
            标的代码.
        market_value : float
            **已废弃**. 仅 <= 0 用作"移除元数据"信号. 实际市值仍由
            PositionStore × MarketDataView 提供.
        is_liquid : bool
            是否为高流动性资产 (写入 ``_position_metadata``).
        """
        with self._lock:
            if market_value <= 0:
                self._position_metadata.pop(instrument_id, None)
            else:
                self._position_metadata[instrument_id] = {"is_liquid": bool(is_liquid)}

    # ─── 内部计算 helpers (D-01 收敛, 2026-05-09) ─────────────────
    # 持仓来自 PositionStore，LCR 的分子分母必须共用一次报价采样。

    def _get_price(self, instrument_id: str) -> float | None:
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

            # BUG-LRM-1 修复 (2026-07-26): get_price_or_none 部分路径返回
            # decimal.Decimal，下游 ``qty * price`` TypeError → 守卫异常 →
            # pipeline fail-closed（与 compliance_limits BUG-CL-1 同根同型）。
            _p = _get_mdv().get_price_or_none(instrument_id)
            return float(_p) if _p is not None else None
        except Exception:
            return None

    def _compute_position_mv_unlocked(self, instrument_id: str) -> float:
        snap = self._store.get(instrument_id)
        if snap is None:
            return 0.0
        # BUG-004 修复:使用 gross exposure(max(|long|+|short|, |net|))替代 |net|,
        # 防止期货多空对冲后 net≈0 导致流动性风险被严重低估。
        gross = abs(snap.long_quantity) + abs(snap.short_quantity)
        qty = max(gross, abs(snap.net_quantity))
        if qty < 1e-10:
            return 0.0
        price = self._get_price(instrument_id)
        if price is None:
            return 0.0
        return qty * price

    def _compute_total_value_unlocked(self) -> float:
        return self._lcr_valuation_unlocked()[1]

    def _compute_liquid_assets_value_unlocked(self) -> float:
        return self._lcr_valuation_unlocked()[2]

    def _lcr_valuation_unlocked(self) -> tuple[float | None, float, float, bool]:
        """同一次持仓与报价计算分子分母；None 是不可用，0 是可靠的零比例。"""
        total = 0.0
        liquid = 0.0
        has_positions = False
        incomplete = False
        for iid, snap in self._store.get_all().items():
            quantities = (snap.long_quantity, snap.short_quantity, snap.net_quantity)
            if not all(math.isfinite(quantity) for quantity in quantities):
                has_positions = True
                incomplete = True
                continue
            gross = abs(snap.long_quantity) + abs(snap.short_quantity)
            qty = max(gross, abs(snap.net_quantity))
            if not math.isfinite(qty):
                has_positions = True
                incomplete = True
                continue
            if qty < 1e-10:
                continue
            has_positions = True
            price = self._get_price(iid)
            if price is None or not math.isfinite(price) or price <= 0:
                incomplete = True
                continue
            value = qty * price
            total += value
            meta = self._position_metadata.get(iid)
            if meta is None or meta.get("is_liquid", True):
                liquid += value
        if incomplete:
            self._warn_lcr_positions_no_value(total)
            return None, math.nan, math.nan, has_positions
        if not (math.isfinite(total) and math.isfinite(liquid)):
            self._warn_lcr_nonfinite(total, liquid)
            return None, total, liquid, has_positions
        if not has_positions:
            return 1.0, total, liquid, False
        if total <= 0:
            self._warn_lcr_positions_no_value(total)
            return None, total, liquid, True
        return liquid / total, total, liquid, True

    def _iter_positions_unlocked(self) -> Iterator[tuple[str, float, dict[str, Any]]]:
        # BUG-004 修复:同上,使用 gross exposure。
        for iid, snap in self._store.get_all().items():
            gross = abs(snap.long_quantity) + abs(snap.short_quantity)
            qty = max(gross, abs(snap.net_quantity))
            if qty < 1e-10:
                continue
            price = self._get_price(iid)
            if price is None:
                continue
            meta = self._position_metadata.get(iid, {"is_liquid": True})
            yield iid, qty * price, meta

    def set_free_float(self, instrument_id: str, free_float: float) -> None:
        """设置流通股本（用于换手率计算）."""
        with self._lock:
            state = self._get_state(instrument_id)
            state.free_float = free_float

    # ─── 统一检查接口（D-12: AbstractGuard._do_check 实现）────────

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """事前检查 — AbstractGuard.check() 入口.

        AbstractGuard.check() 已加 self._lock (RLock), check_can_open
        的内部 ``with self._lock`` 同线程可重入, 安全。
        """
        inst_id = (
            kwargs["inst_id"]
            if "inst_id" in kwargs
            else kwargs["instrument_id"]
            if "instrument_id" in kwargs
            else (args[0] if args else "")
        )
        mv = (
            kwargs.get("mv")
            if kwargs.get("mv") is not None
            else kwargs.get("market_value")
            if kwargs.get("market_value") is not None
            else (args[1] if len(args) > 1 else 0.0)
        )
        total_value = kwargs.get("total_value")
        cr = self.check_can_open(
            instrument_id=inst_id,
            market_value=mv,  # type: ignore[arg-type]
            total_value=total_value,
            side=kwargs.get("side", "BUY"),
        )
        return cr.to_guard_result()

    # ─── 向后兼容接口 ─────────────────────────────────────────

    def check_can_open(
        self,
        instrument_id: str,
        market_value: float,
        *,
        total_value: float | None = None,
        side: str = "BUY",
    ) -> LiquidityCheckResult:
        """事前流动性检查：是否允许开仓.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        market_value : float
            本次开仓市值.
        total_value : float | None
            组合总市值.
        side : str
            明确现货 SELL 只跳过新增的组合 LCR 开仓约束，仍检查交易流动性。

        Returns
        -------
        LiquidityCheckResult
        """
        result = self._check_can_open_locked(
            instrument_id, market_value, total_value=total_value, side=side
        )
        # J3-B3 CL-LRM-02（2026-09-28）：拒单审计统一在**锁外**落 —— 此前无数据 /
        # 陈旧两类最常见 fail-closed 早退绕过 _record_audit，get_audit_log 恒空、
        # 「为何拒单」不可查。审计链含 dyn_audit 落盘 + 跨进程文件锁
        # （exclusive_file_lock 先数十次 0.1s 重试再阻塞兜底），必须留在锁外：
        # AbstractGuard.check() 自身的持锁路径与本方法的直接调用方（risk_pipeline
        # 的 _check_lrm 不持锁）都不能被磁盘 I/O 阻塞在进程级守卫锁里
        # （J3-B3 独立审计修正，2026-09-29）。
        if result.violations:
            self._record_audit("VIOLATION", instrument_id, result.violations)
        if result.warnings:
            self._record_audit("WARNING", instrument_id, result.warnings)
        return result

    def _check_can_open_locked(
        self,
        instrument_id: str,
        market_value: float,
        *,
        total_value: float | None = None,
        side: str = "BUY",
    ) -> LiquidityCheckResult:
        """``check_can_open`` 的锁内计算体（审计统一由外层在锁外落）。"""
        result = LiquidityCheckResult()

        with self._lock:
            state = self._states.get(instrument_id)
            if state is None:
                result.allowed = False
                result.violations.append(
                    f"标的 {instrument_id} 无流动性数据，安全拒单 (fail-closed)"
                )
                result.metrics = LiquidityRiskMetrics(instrument_id=instrument_id)
                return result

            # G2 陈旧闸: 超龄旧数据按无数据处理。
            age = _now_ts() - state.last_update_ts
            if age > self._max_staleness_sec:
                result.allowed = False
                result.violations.append(
                    f"流动性数据陈旧: {instrument_id} 距上次喂数 {age:.0f}s > {self._max_staleness_sec:.0f}s"
                )
                result.metrics = self._compute_metrics(state)
                return result

            metrics = self._compute_metrics(state)
            result.metrics = metrics

            if metrics.avg_daily_volume < self._min_daily_volume:
                result.allowed = False
                result.violations.append(
                    f"日均成交量不足: {instrument_id} "
                    f"avg_vol={metrics.avg_daily_volume:.0f} < {self._min_daily_volume:.0f}"
                )

            if metrics.spread_bps > self._max_spread_bps:
                result.allowed = False
                result.violations.append(
                    f"买卖价差过大: {instrument_id} "
                    f"spread={metrics.spread_bps:.1f}bps > {self._max_spread_bps:.1f}bps"
                )

            if metrics.amihud_ratio > self._max_amihud:
                # R-P1-1 修复: Amihud 超标改为 fail-closed (拒单), 不再仅 WARNING
                result.allowed = False
                result.violations.append(
                    f"Amihud 非流动性偏高: {instrument_id} "
                    f"amihud={metrics.amihud_ratio:.6f} > {self._max_amihud:.6f}"
                )

            impact = self._estimate_impact(state, market_value)
            result.estimated_impact_bps = impact
            if impact > self._max_impact_bps:
                result.allowed = False
                result.violations.append(
                    f"预估冲击成本过大: {instrument_id} "
                    f"impact={impact:.1f}bps > {self._max_impact_bps:.1f}bps"
                )

            from my_trader_pkg.adapters.common.futures_helpers import is_futures

            # 期货 SELL 可能开空，不能仅凭方向认作减仓。
            reducing_spot = str(side).upper() in ("SELL", "2") and not is_futures(instrument_id)
            lcr, portfolio_value, _, has_positions = self._lcr_valuation_unlocked()
            if not reducing_spot and lcr is None:
                result.allowed = False
                result.violations.append("组合持仓估值不完整，LCR 不可用，安全拒绝开仓")
            elif not reducing_spot and lcr is not None and lcr < self._lcr_min:
                result.allowed = False
                result.violations.append(
                    f"流动性覆盖率 LCR={lcr:.6f} < 最低阈值 {self._lcr_min:.6f}"
                )

            # 集中度与 LCR 复用同次估值，避免行情两读变化。
            tv = total_value if total_value is not None else portfolio_value
            if tv > 0 and market_value > 0:
                concentration = market_value / tv
                # 第八轮 G2 修复: mid_price 仅在 bid>0 and ask>0 时采样，
                # 喂 bid=0 时 mid_price=0 → 除零抛 ZeroDivisionError 被
                # risk_pipeline 升级为整单误拒；加 mid_price>0 前置。
                if concentration > 0.20 and metrics.avg_daily_volume > 0 and metrics.mid_price > 0:
                    days_to_absorb = market_value / (
                        metrics.avg_daily_volume * metrics.mid_price * 0.10
                    )
                    if days_to_absorb > 5:
                        result.warnings.append(
                            f"持仓集中度+流动性风险: {instrument_id} "
                            f"集中度={concentration:.1%} 预计需{days_to_absorb:.1f}日消化"
                        )
            elif market_value > 0 and has_positions:
                # J3-15 (J3 初筛 2026-09-22, 与 J3-02 同根): tv≤0/非有限且有持仓时
                # 集中度预警原被静默跳过 —— 与 LCR 同判别：真空仓跳过合理，
                # 有持仓全缺价必须可见（tv>0 为 False 同时覆盖 NaN）。
                result.warnings.append(
                    f"组合总市值不可用 (tv={tv!r}) 且存在持仓, 集中度预警被跳过: "
                    f"{instrument_id} —— 持仓行情疑似缺价, 请核实数据源"
                )

        return result

    def liquidation_stress_test(
        self,
        instrument_id: str,
        position_value: float,
        *,
        max_participation_rate: float = 0.10,
        max_days: int = 10,
    ) -> LiquidationStressResult:
        """平仓压力测试.

        估算在正常市场条件下清仓所需的交易日数和冲击成本.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        position_value : float
            持仓市值.
        max_participation_rate : float
            最大日参与率（不超过日成交量的此比例）.
        max_days : int
            最大允许清仓天数.

        Returns
        -------
        LiquidationStressResult
        """
        with self._lock:
            state = self._states.get(instrument_id)
            if state is None:
                return LiquidationStressResult(
                    instrument_id=instrument_id,
                    position_value=position_value,
                    feasible=False,
                )

            metrics = self._compute_metrics(state)

            if metrics.avg_daily_volume <= 0 or metrics.mid_price <= 0:
                return LiquidationStressResult(
                    instrument_id=instrument_id,
                    position_value=position_value,
                    feasible=False,
                )

            daily_volume_value = metrics.avg_daily_volume * metrics.mid_price
            max_daily_sell = daily_volume_value * max_participation_rate

            if max_daily_sell <= 0:
                return LiquidationStressResult(
                    instrument_id=instrument_id,
                    position_value=position_value,
                    feasible=False,
                )

            days = math.ceil(position_value / max_daily_sell)
            impact = self._estimate_impact(state, position_value)
            cost = position_value * impact / 10000

            feasible = days <= max_days and impact <= self._max_impact_bps * 2

            return LiquidationStressResult(
                instrument_id=instrument_id,
                position_value=position_value,
                days_to_liquidate=days,
                estimated_impact_bps=impact,
                estimated_cost=cost,
                feasible=feasible,
            )

    def get_metrics(self, instrument_id: str) -> LiquidityRiskMetrics:
        """获取单标的流动性指标."""
        with self._lock:
            state = self._states.get(instrument_id)
            if state is None:
                return LiquidityRiskMetrics(instrument_id=instrument_id)
            return self._compute_metrics(state)

    _LCR_WARN_INTERVAL_SEC = 300.0

    def _warn_lcr_nonfinite(self, total: float, liquid: float | None) -> None:
        """LCR 市值链非有限值节流告警（审计 2026-09-13 MS-A-10）."""
        now = time.time()
        if now - self._lcr_warn_ts >= self._LCR_WARN_INTERVAL_SEC:
            self._lcr_warn_ts = now
            logger.warning(
                "LiquidityRiskMonitor: 组合市值非有限 (total=%r, liquid=%r), "
                "LCR 不可计算按 0 保守返回 —— 请核实持仓行情数据源",
                total,
                liquid,
            )

    def _has_open_positions_unlocked(self) -> bool:
        """PositionStore 中是否存在非零持仓（J3-02 判别「真空仓」用）.

        与 ``_compute_total_value_unlocked`` 同口径取 gross exposure：
        qty = max(|long|+|short|, |net|)，≥1e-10 视为有仓。
        """
        for snap in self._store.get_all().values():
            gross = abs(snap.long_quantity) + abs(snap.short_quantity)
            qty = max(gross, abs(snap.net_quantity))
            if qty >= 1e-10:
                return True
        return False

    def _warn_lcr_positions_no_value(self, total: float) -> None:
        """非零持仓缺价或估值不完整时节流告警，部分缺价同样不可伪装健康。"""
        now = time.time()
        if now - self._lcr_nopos_warn_ts >= self._LCR_WARN_INTERVAL_SEC:
            self._lcr_nopos_warn_ts = now
            logger.warning(
                "LiquidityRiskMonitor: 存在非零持仓但组合估值不完整 (已知 total=%r), "
                "LCR 不可计算按 0 保守返回 —— 请核实行情数据源",
                total,
            )

    def get_lcr(self) -> float:
        """获取流动性覆盖率（LCR）.

        LCR = 高流动性资产市值 / 组合总市值

        D-01: 总市值与流动资产市值均按需从 PositionStore × MDV 计算.
        """
        with self._lock:
            lcr, _, _, _ = self._lcr_valuation_unlocked()
            return 0.0 if lcr is None else lcr

    def snapshot(self) -> LiquiditySnapshot:
        """生成流动性风险快照."""
        with self._lock:
            lcr, _, _, _ = self._lcr_valuation_unlocked()
            snap = LiquiditySnapshot(
                snapshot_at=datetime.now(tz=CN_TZ).isoformat(),
                total_instruments=len(self._states),
                lcr=0.0 if lcr is None else lcr,
            )

            for iid, state in self._states.items():
                metrics = self._compute_metrics(state)
                detail: dict[str, Any] = {
                    "amihud": metrics.amihud_ratio,
                    "avg_volume": metrics.avg_daily_volume,
                    "spread_bps": metrics.spread_bps,
                    "mid_price": metrics.mid_price,
                }
                snap.details[iid] = detail

                if metrics.avg_daily_volume < self._min_daily_volume:
                    snap.low_liquidity_count += 1
                if metrics.spread_bps > self._max_spread_bps:
                    snap.high_spread_count += 1

            return snap

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._audit_store.get_entries(limit)

    def clear_for_test(self) -> None:
        """测试辅助: 清空流动性状态/持仓元数据与审计日志, 不销毁单例对象."""
        with self._lock:
            self._states.clear()
            self._position_metadata.clear()
            self._audit_store.clear()

    def _get_state(self, instrument_id: str) -> _InstrumentLiquidityState:
        if instrument_id not in self._states:
            self._states[instrument_id] = _InstrumentLiquidityState(
                instrument_id, window=self._window
            )
        return self._states[instrument_id]

    def _compute_metrics(self, state: _InstrumentLiquidityState) -> LiquidityRiskMetrics:
        """计算流动性指标."""
        amihud = 0.0
        if state.returns and state.turnovers:
            ratios = []
            for r, to in zip(state.returns, state.turnovers, strict=False):
                if to > 0:
                    ratios.append(abs(r) / to)
            if ratios:
                amihud = sum(ratios) / len(ratios) * 1e6

        # G2: 取完整交易日均值; 冷启动退化当日累计(偏保守, fail-closed 方向)。
        if state.daily_volumes:
            avg_vol = sum(state.daily_volumes) / len(state.daily_volumes)
        else:
            avg_vol = state.day_volume

        if state.daily_turnovers:
            avg_turnover = sum(state.daily_turnovers) / len(state.daily_turnovers)
        else:
            avg_turnover = state.day_turnover

        spread_bps = 0.0
        bid_ask = 0.0
        if state.spreads:
            avg_spread = sum(state.spreads) / len(state.spreads)
            spread_bps = avg_spread * 10000
            bid_ask = avg_spread

        mid = 0.0
        if state.mid_prices:
            mid = state.mid_prices[-1]

        return LiquidityRiskMetrics(
            instrument_id=state.instrument_id,
            amihud_ratio=amihud,
            avg_daily_volume=avg_vol,
            avg_daily_turnover=avg_turnover,
            spread_bps=spread_bps,
            bid_ask_spread=bid_ask,
            mid_price=mid,
            last_volume=state.last_volume,
            sample_count=len(state.returns),
            # G2 修复: 真实喂数时刻, 不以读取时刻伪造新鲜度。
            updated_at=(
                datetime.fromtimestamp(state.last_update_ts, tz=CN_TZ).isoformat()
                if state.last_update_ts > 0
                else ""
            ),
        )

    def _estimate_impact(
        self,
        state: _InstrumentLiquidityState,
        market_value: float,
    ) -> float:
        """预估冲击成本（bps）.

        使用简化的 Almgren-Chriss 平方根模型：
        impact = sigma * sqrt(Q / V) * 10000

        其中:
          sigma = 日波动率
          Q = 拟交易金额
          V = 日均成交金额

        H-01 修复 (2026-05-28, audit #275): ``state.turnovers`` 的唯一写入路径
        ``update_daily_summary`` 在生产代码无 caller, 实盘 turnovers 始终空 →
        原实现静默返 0.0 让所有大单冲击成本检查放行。改为：

        1. turnovers 不空 → 原日频 Almgren-Chriss 路径
        2. turnovers 空 → 退化用盘中 ``last_volume × last_price`` 估算当日 turnover
        3. 盘中 turnover 也算不出 (last_volume / last_price ≤ 0) → fail-closed 返 99999
        4. returns 样本 < 2 → 用默认 sigma=1% 估算 (不再静默返 0)
        """
        if state.turnovers:
            avg_turnover = sum(state.turnovers) / len(state.turnovers)
        else:
            intraday_turnover = state.last_volume * state.last_price
            if intraday_turnover <= 0:
                return 99999.0
            avg_turnover = intraday_turnover

        if avg_turnover <= 0:
            return 99999.0

        returns_list = list(state.returns)
        if len(returns_list) < 2:
            sigma = 0.01
        else:
            mean_ret = sum(returns_list) / len(returns_list)
            variance = sum((r - mean_ret) ** 2 for r in returns_list) / (len(returns_list) - 1)
            sigma = math.sqrt(variance) if variance > 0 else 0.01

        # P2-20260616-01 修复 (GLM-5.1 audit): market_value <= 0 时 participation
        # 为负 → math.sqrt 崩溃 (ValueError: math domain error)。当前调用方
        # (check_can_open / liquidation_stress_test) 语义上应传正值, 但函数签名
        # 接受 float 无前置校验, 未来调用方可能误传负值。fail-closed 返 99999.0。
        if market_value <= 0:
            return 99999.0
        participation = market_value / avg_turnover
        # R5-06 (2026-09-20): √公式收敛到模块级纯函数 impact_bps_sqrt（消双实现,
        # 回测侧 strategy_support._backtest_helpers 同源复用）。
        impact_bps = impact_bps_sqrt(participation, sigma)

        return impact_bps

    def _record_audit(self, level: str, instrument_id: str, messages: list[str]) -> None:
        """D-12: 改名避开 AbstractGuard._audit 方法名冲突."""
        self._audit_store.record(level, instrument_id, messages)


from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_raw_get_liquidity_risk_monitor, _shutdown_liquidity_risk_monitor = threadsafe_lazy_with_shutdown(
    lambda: LiquidityRiskMonitor()
)


def get_liquidity_risk_monitor() -> LiquidityRiskMonitor:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    monitor = getattr(ctx, "liquidity_monitor", None) if ctx is not None else None
    if monitor is not None:
        return monitor
    return _raw_get_liquidity_risk_monitor()


def reset_liquidity_risk_monitor_for_test() -> None:
    """测试辅助: 清空 ``LiquidityRiskMonitor`` 跨测试泄漏态并复位模块级单例.

    优先 ``clear_for_test()`` 清内部状态/元数据; 再 ``_shutdown_liquidity_risk_monitor()``
    置 lazy 槽为 ``None``, 避免全量套件中 ``update_quote`` / ``update_position`` 残留泄漏到
    后续 submit / 风控路径. 不调用 ``get_liquidity_risk_monitor()`` 以免意外构造尚未
    存在的单例; ``engine_context`` 上的 monitor 若存在则就地 ``clear_for_test()``.
    """
    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        monitor = getattr(ctx, "liquidity_monitor", None) if ctx is not None else None
        if monitor is not None:
            monitor.clear_for_test()
    except ImportError:
        logger.debug("清理 liquidity_monitor 失败，跳过并继续复位模块单例", exc_info=True)
        pass
    _shutdown_liquidity_risk_monitor()


__all__ = [
    "LiquidationStressResult",
    "LiquidityCheckResult",
    "LiquidityRiskMetrics",
    "LiquidityRiskMonitor",
    "LiquiditySnapshot",
    "get_liquidity_risk_monitor",
    "reset_liquidity_risk_monitor_for_test",
]
