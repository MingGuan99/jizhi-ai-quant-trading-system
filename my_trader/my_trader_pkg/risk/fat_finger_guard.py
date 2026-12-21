"""Fat-finger 防护模块 (P01 收敛, 2026-05-07)

检测订单数量/金额异常大（如 > 10x 历史正常量），异常时返回
``GuardResult(allowed=False)``.

拒单语义（P0-D 澄清, 2026-05-20）
--------------------------------
``check()`` 返回 ``allowed=False`` **就是拒单**，不是"软提示".
``risk_pipeline._check_ffg`` 收到 ``allowed=False`` 直接
``GuardResult.deny``，整条风控流水线 reject —— 自动化策略路径
**无法绕过**. 旧 docstring "要求二次确认" 措辞会让人误判为可绕过的
软门控（实际不是），已更正. "二次确认" 仅指 Web 人工下单场景下
IPC 层可把 deny 渲染成"需人工确认"的 UX，与自动化拒单不冲突.

设计要点
--------
- 滑动窗口跟踪最近 N 笔订单的 quantity，新订单 > multiplier × 中位数
  触发拒单（相对防线，自适应、账户无关，拦"多打一位"误操作）
- ``abs_max_qty`` 绝对数量上限（兜底，拦程序 bug 级天文数字）
- ``max_notional`` / ``max_nav_ratio`` 金额维度上限 —— **默认 0=禁用**，
  需按账户规模显式配置；未配置时 __init__ 记 WARNING（P0-D）
- ``strict_on_insufficient`` 默认 True：历史样本不足时拒单（拦无基线的标的）
- 继承 AbstractGuard → 统一线程安全/日志/审计/配置订阅

P01 收敛变更:
  - 继承 AbstractGuard 统一 _lock / _cfg / _logger / _audit
  - check() 返回 GuardResult 替代 tuple[bool, str]
  - get_fat_finger_guard() 经 engine_context + threadsafe_lazy_with_shutdown 获取单例
"""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from collections.abc import Sequence
from typing import Any

# §11 D：涨跌停取值唯一入口(G0 横切 helper)。下单价越过涨跌停 = 乌龙指,
# 统一走此入口取价,禁自读 upper_limit/lower_limit + 自做 isfinite/0.0/哨兵兜底。
# is_futures：把"穿涨跌停硬拒"收敛到**期货**(详见 _do_check 涨跌停校验块注释)。
from my_trader_pkg.adapters.common.futures_helpers import get_price_limits, is_futures
from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.guard_result import GuardResult

logger = logging.getLogger(__name__)


class FatFingerGuard(AbstractGuard):
    """Fat-finger 防护器.

    跟踪每标的的历史订单数量，检测异常大单.
    继承 AbstractGuard，统一风控守卫基础设施.

    Usage
    -----
    >>> guard = FatFingerGuard()
    >>> guard.record("600000.SH", 100)
    >>> guard.record("600000.SH", 200)
    >>> result = guard.check("600000.SH", 500)
    >>> if not result.allowed:
    ...     print(f"需要二次确认: {result.reason}")

    向后兼容::

        ok, reason = guard.check_tuple("600000.SH", 500)
    """

    _guard_name: str = "FatFingerGuard"

    def __init__(
        self,
        *,
        multiplier: float | None = None,
        min_samples: int | None = None,
        window_size: int | None = None,
        abs_max_qty: float | None = None,
        max_notional: float | None = None,
        max_nav_ratio: float | None = None,
        strict_on_insufficient: bool | None = None,
    ) -> None:
        super().__init__()

        from my_trader_pkg.common.config_constants import get_risk_config

        _rc = get_risk_config()

        self._multiplier = (
            multiplier
            if multiplier is not None
            else self._cfg.get_float("risk.fat_finger.multiplier", _rc.fat_finger_multiplier)
        )
        self._min_samples = (
            min_samples
            if min_samples is not None
            else self._cfg.get_int("risk.fat_finger.min_samples", _rc.fat_finger_min_samples)
        )
        self._window = (
            window_size
            if window_size is not None
            else self._cfg.get_int("risk.fat_finger.window_size", _rc.fat_finger_window_size)
        )
        self._abs_max_qty = (
            abs_max_qty
            if abs_max_qty is not None
            else self._cfg.get_float("risk.fat_finger.abs_max_qty", _rc.fat_finger_abs_max_qty)
        )
        self._max_notional = (
            max_notional
            if max_notional is not None
            else self._cfg.get_float("risk.fat_finger.max_notional", _rc.fat_finger_max_notional)
        )
        self._max_nav_ratio = (
            max_nav_ratio
            if max_nav_ratio is not None
            else self._cfg.get_float("risk.fat_finger.max_nav_ratio", _rc.fat_finger_max_nav_ratio)
        )
        self._strict_on_insufficient = (
            strict_on_insufficient
            if strict_on_insufficient is not None
            else self._cfg.get_bool(
                "risk.fat_finger.strict_on_insufficient", _rc.fat_finger_strict_on_insufficient
            )
        )

        # C-002 修复：检测 ConfigManager 降级，三项保护（数量上限/金额上限/NAV比例）
        # 在 ConfigManager 不可用时全部降级为 0.0/False → 胖手指风控静默失效。
        # 降级时拒绝所有交易（安全侧），同时记录 warning 日志。
        self._degraded = False
        degraded_reasons: list[str] = []
        if self._abs_max_qty <= 0:
            degraded_reasons.append(f"abs_max_qty={self._abs_max_qty}")
        if self._max_notional <= 0:
            degraded_reasons.append(f"max_notional={self._max_notional}")
        if self._max_nav_ratio <= 0:
            degraded_reasons.append(f"max_nav_ratio={self._max_nav_ratio}")
        if len(degraded_reasons) >= 2:
            self._degraded = True
            self._logger.warning(
                "FatFingerGuard 配置降级检测：多项保护已失效 (%s)，"
                "将拒绝所有交易（安全侧）。请检查 ConfigManager 和 "
                "MT_RISK_FAT_FINGER_MAX_NOTIONAL / MT_RISK_FAT_FINGER_MAX_NAV_RATIO 环境变量",
                ", ".join(degraded_reasons),
            )

        # 注册配置热更新回调，配置恢复时自动重置 _degraded 状态
        self._cfg.subscribe("risk.fat_finger.max_notional", self._on_config_changed)
        self._cfg.subscribe("risk.fat_finger.max_nav_ratio", self._on_config_changed)
        self._cfg.subscribe("risk.fat_finger.abs_max_qty", self._on_config_changed)

        self._history: dict[str, list[float]] = defaultdict(list)
        self._last_access: dict[str, float] = {}
        self._max_keys: int = 500
        risk_cfg = get_risk_config()
        # 预存 P0 修复（2026-06-15 审计）：get_risk_config() 返回 RiskConfigSnapshot
        # dataclass（无 .get 方法），原 `risk_cfg.get(...)` 在 __init__ 必抛
        # AttributeError → FatFingerGuard 单例初始化崩 → CommandDispatcher 构造崩
        # → 引擎装配崩。改用 getattr 兜底，语义与原 `.get(key, default)` 等价。
        self._abnormal_threshold = getattr(risk_cfg, "fat_finger_abnormal_threshold", 30)
        self._abnormal_window_sec = getattr(risk_cfg, "fat_finger_abnormal_window_sec", 5.0)
        self._recent_record_timestamps: list[float] = []

        # P0-D (2026-05-20): 金额维度防护(notional / nav_ratio)默认 0=禁用,
        # 仅 multiplier(相对中位数)+ abs_max_qty(绝对数量)生效. 金额绝对上限
        # 与账户规模强相关、无万能默认值, 须由用户按账户规模显式配置.
        # 启动期 WARNING 让运维可见此防护缺口, 避免误以为金额防线已生效.
        if self._max_notional <= 0 and self._max_nav_ratio <= 0:
            # RISK-FFG-01 修复：生产环境强制要求配置 max_notional 或 max_nav_ratio，
            # 否则启动拒绝 —— 金额维度防护缺失意味着单笔大额乌龙指无法被拦截。
            # 实盘判定必须与下单门控同源（audit/#275 M-03/M-04）：用严格 "1" 语义
            # env_truthy_strict_one，与 live_trading_guard / pre_flight 门控口径一致。
            # 勿改回宽松 env_bool —— 运行时下单闸只认 "1"，宽松解析会让
            # "true/yes/on" 在此强制 raise 而订单闸却保持 dry-run（#3317 审计遗留
            # 修复的 pre_flight 口径分叉，2026-08-14）。
            from my_trader_pkg.env_utils import env_truthy_strict_one

            # audit 2026-08-15（C 组预审 C-M5）：通道等价 —— 原判定只看华鑫闸，
            # xtquant-only / ctp-only 实盘时金额维度防护缺失仅 warning 放行
            # （与华鑫实盘 raise 拒绝不对等）。三通道闸任一严格 "1" 即强制。
            _any_live_gate = (
                env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")
                or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
                or env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
            )
            if _any_live_gate:
                self._logger.critical(
                    "FatFingerGuard 金额维度防护未启用 (max_notional=%.0f, max_nav_ratio=%.2f) — "
                    "生产环境(MT_LIVE_TRADING_ALLOW=1)必须配置 risk.fat_finger.max_notional "
                    "或 risk.fat_finger.max_nav_ratio，拒绝启动！",
                    self._max_notional,
                    self._max_nav_ratio,
                )
                raise RuntimeError(
                    f"FatFingerGuard: 生产环境必须配置金额维度防护 "
                    f"(max_notional={self._max_notional}, max_nav_ratio={self._max_nav_ratio}). "
                    f"请设置 risk.fat_finger.max_notional 或 risk.fat_finger.max_nav_ratio"
                )
            self._logger.warning(
                "FatFingerGuard 金额维度防护未启用 (max_notional=%.0f, max_nav_ratio=%.2f) — "
                "当前仅 multiplier=%.0fx 中位数 + abs_max_qty=%.0f 股 生效. "
                "实盘强烈建议按账户规模配置 risk.fat_finger.max_notional "
                "(单笔名义金额上限) 或 risk.fat_finger.max_nav_ratio (占净值比例上限).",
                self._max_notional,
                self._max_nav_ratio,
                self._multiplier,
                self._abs_max_qty,
            )

    def record(self, instrument_id: str, quantity: float) -> None:
        """记录一笔订单的 quantity 到历史窗口.

        用于积累"正常"交易规模基线.策略/Web 完成的下单都应调用此方法.

        异常行情保护：当短时间内（_abnormal_window_sec）记录数超过
        _abnormal_threshold 时暂停收集，防止撤单潮/高频操作污染基线.
        """
        if quantity <= 0 or not math.isfinite(quantity):
            return

        import time as _time

        now = _time.monotonic()
        with self._lock:
            self._recent_record_timestamps.append(now)
            cutoff = now - self._abnormal_window_sec
            self._recent_record_timestamps = [
                t for t in self._recent_record_timestamps if t > cutoff
            ]
            if len(self._recent_record_timestamps) > self._abnormal_threshold:
                self._logger.warning(
                    "异常记录速率 (%.0f条/%.1fs)，暂停收集以保护基线",
                    len(self._recent_record_timestamps),
                    self._abnormal_window_sec,
                )
                return

            self._last_access[instrument_id] = now
            window = self._history[instrument_id]
            window.append(quantity)
            if len(window) > self._window:
                self._history[instrument_id] = window[-self._window :]
            while len(self._history) > self._max_keys:
                empty_keys = [k for k, v in self._history.items() if not v]
                if empty_keys:
                    for k in empty_keys:
                        self._history.pop(k, None)
                        self._last_access.pop(k, None)
                else:
                    sorted_by_access = sorted(self._last_access.items(), key=lambda x: x[1])
                    evict_count = max(1, len(self._history) // 20)
                    for k, _ in sorted_by_access[:evict_count]:
                        self._history.pop(k, None)
                        self._last_access.pop(k, None)

    def _median(self, values: Sequence[float]) -> float:
        if not values:
            return 0.0
        sorted_vals = sorted(values)
        n = len(sorted_vals)
        if n % 2 == 1:
            return sorted_vals[n // 2]
        return (sorted_vals[n // 2 - 1] + sorted_vals[n // 2]) / 2.0

    def _price_limit_violation(self, instrument_id: str, price: float | None) -> GuardResult | None:
        """涨跌停穿越硬拒判定(§11 D，D-fix F4 收敛到期货)—— **唯一权威实现**。

        命中越停返 deny 的 ``GuardResult``;无越停 / 不适用(非期货 / 无价 / limit
        缺失)返 ``None``。下单价越过涨跌停 = 乌龙指。

        **为什么用 is_futures 守卫(只对期货生效)**:A 股(华鑫)同样带真实涨跌停,
        但 A 股越停由**注册更早**的权威价格校验 order_validators.validate_price 负责
        ——它在 risk_pipeline 的 Price guard(Layer 0.5)拦,而 FatFinger 是 Layer 4,
        pipeline 首个 deny 即 break,故 A 股越停单到不了本块就已被 validate_price 拒。
        本块若不收敛,会与 validate_price **同语义重复**(违 authority_sources.md #1
        「禁止同语义、双实现」)。期货(CTP)走独立执行链、不经 huaxin validate_price,
        故穿涨跌停硬拒由本块承担。分层关系:A 股 → validate_price;期货 → 本块。

        取价统一走 G0 唯一入口 get_price_limits(内部完成 NaN / 非有限 / <=0 / 华鑫
        默认 0.0 / CTP DBL_MAX 哨兵兜底,任一侧无效 → 该侧 None)。无 side 参,采对称
        区间 price ∈ [lower, upper] 拦截(乌龙指语义对称恰当;扩 side 属更大 scope
        留后续)。**limit 为 None(停牌 / 华鑫 0.0 / CTP DBL_MAX 哨兵)时跳过、绝不
        deny** —— 停牌只是无新报价,不代表穿停(遵 daily_loss
        _compute_unrealized_pnl_unlocked 缺行情贡献按 0 的权威约束),否则停牌期会
        全量假 breach 拒单。

        **纯只读**(不触碰 self._history 等可变状态),故无需持锁,可被持锁的
        :meth:`_do_check`(经 risk_pipeline)与不持锁的 :meth:`check_price_limit`
        (经 CTP 执行链)共用同一权威实现。
        """
        if not (
            is_futures(instrument_id) and price is not None and price > 0 and math.isfinite(price)
        ):
            return None
        upper, lower = get_price_limits(instrument_id)
        if upper is not None and price > upper:
            return self._deny(
                reason=(f"下单价 {price:,.2f} 超过涨停 {upper:,.2f}，疑似乌龙指，请二次确认"),
                guard_name=self._guard_name,
            )
        if lower is not None and price < lower:
            return self._deny(
                reason=(f"下单价 {price:,.2f} 跌破跌停 {lower:,.2f}，疑似乌龙指，请二次确认"),
                guard_name=self._guard_name,
            )
        return None

    def _abs_qty_violation(self, quantity: float) -> GuardResult | None:
        """数量基础 sanity:非法数量(<=0 / 非有限)或超 ``abs_max_qty`` 绝对天花板 → 返
        deny 的 ``GuardResult``;正常 → ``None`` —— **唯一权威实现**。

        ``abs_max_qty`` 是单位中立的「绝对订单数量上限」backstop:A 股语义为股、期货为手;
        默认 1,000,000 对两者都是远超任何合法单的程序 bug 级天花板(拦整型溢出 / 单位错算
        等乌龙指),作 sanity 足够(精确的按品种手数 / 持仓上限属 EnginePositionGuard 与业务
        配置,非本绝对天花板职责)。

        **纯只读**(不触碰可变状态),无需持锁,可被持锁的 :meth:`_do_check`(经
        risk_pipeline)与不持锁的 :meth:`check_abs_qty`(经 CTP 执行链)共用同一实现
        (对齐 :meth:`_price_limit_violation` 的共享范式,authority_sources.md #1)。
        """
        if not math.isfinite(quantity) or quantity <= 0:
            return self._deny(
                reason=f"无效订单数量: {quantity}",
                guard_name=self._guard_name,
                severity="violation",
            )
        if quantity > self._abs_max_qty:
            return self._deny(
                reason=(
                    f"订单数量 {quantity:,.0f} 超过绝对上限 "
                    f"{self._abs_max_qty:,.0f}，请确认是否正确"
                ),
                guard_name=self._guard_name,
            )
        return None

    def _price_nav_violation(
        self,
        price: float | None,
        nav: float | None,
    ) -> GuardResult | None:
        """下单价 / 净值非有限值 sanity:NaN / inf → 返 deny 的 ``GuardResult``;
        正常 / 未提供 → ``None`` —— **唯一权威实现**。

        动态审计 D6 修复(``tests/audit_regression/test_audit_fat_finger_nav_nonfinite_failopen.py``
        红测试坐实):nav_ratio 分支原条件 ``nav > 0 and price is not None`` 不校验
        ``math.isfinite``,使 NaN / inf 静默绕过占比风控(fail-open):

          - ``price=NaN``: ``notional=qty*NaN=NaN``, ``NaN>threshold`` 恒 False → 放行
          - ``nav=NaN``: ``nav>0`` 对 NaN 为 False → 整段跳过 → 放行
          - ``nav=inf``: ``nav>0`` 为 True, ``ratio=notional/inf=0`` → 不超 → 放行
          - ``price=inf``: ``notional=inf``, ``inf>threshold`` 为 True → 偶然挡(非显式 deny)

        与 :meth:`_abs_qty_violation` 对非有限 quantity **直接 deny** 的既有哲学对齐 ——
        风控 guard 对垃圾输入 fail-closed,绝不放行(§0 / §2 风控 guard 行红线)。

        **纯只读**(不触碰可变状态),无需持锁,可被持锁的 :meth:`_do_check` 共用。

        仅校验非有限维度:``price <= 0`` / ``nav <= 0`` 不在本方法职责(由 notional /
        nav_ratio 分支的 ``> 0`` 守卫自然跳过,语义=「该维度不生效」而非「无效输入」,
        与 :meth:`_abs_qty_violation` 拒 ``quantity <= 0`` 不同——数量为 0 / 负是非法订单,
        价格 / 净值为 0 可能是「未报价 / 未提供」语义,不混同)。
        """
        if price is not None and not math.isfinite(price):
            return self._deny(
                reason=f"无效下单价（非有限值）: {price}",
                guard_name=self._guard_name,
                severity="violation",
            )
        if nav is not None and not math.isfinite(nav):
            return self._deny(
                reason=f"无效净值（非有限值）: {nav}",
                guard_name=self._guard_name,
                severity="violation",
            )
        return None

    def _on_config_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        """配置热更新回调：当保护参数变化时，双向评估 _degraded 状态。"""
        with self._lock:
            # 重新读取当前配置值
            self._max_notional = self._cfg.get_float(
                "risk.fat_finger.max_notional", self._max_notional
            )
            self._max_nav_ratio = self._cfg.get_float(
                "risk.fat_finger.max_nav_ratio", self._max_nav_ratio
            )
            self._abs_max_qty = self._cfg.get_float(
                "risk.fat_finger.abs_max_qty", self._abs_max_qty
            )
            # 双向评估降级状态
            degraded_count = sum(
                1 for v in [self._abs_max_qty, self._max_notional, self._max_nav_ratio] if v <= 0
            )
            if self._degraded and degraded_count < 2:
                self._degraded = False
                self._logger.info(
                    "FatFingerGuard: 配置已恢复，退出降级模式 (abs_max_qty=%s, max_notional=%s, max_nav_ratio=%s)",
                    self._abs_max_qty,
                    self._max_notional,
                    self._max_nav_ratio,
                )
            elif not self._degraded and degraded_count >= 2:
                self._degraded = True
                self._logger.warning(
                    "FatFingerGuard: 配置降级检测：多项保护已失效，进入降级模式 (abs_max_qty=%s, max_notional=%s, max_nav_ratio=%s)",
                    self._abs_max_qty,
                    self._max_notional,
                    self._max_nav_ratio,
                )

    def _do_check(
        self,
        instrument_id: str,
        quantity: float,
        *,
        price: float | None = None,
        nav: float | None = None,
        reduce_only: bool = False,
    ) -> GuardResult:
        """``reduce_only=True``（可证明的平仓/减仓单）跳过**开仓类防线**：
        ``max_notional`` / ``max_nav_ratio`` 两条金额上限，以及历史样本不足的
        strict 拒单与历史中位数倍数（数量已被持仓证明）。其余检查一律照常：
        配置降级 fail-closed、``abs_max_qty`` 绝对数量、价格/净值非有限、
        涨跌停穿越。

        为什么只豁免开仓类防线：胖手指的金额/基线维度防的是「异常大额新开敞口」，
        而降险 SELL 的数量已由持仓证明（调用方 ``_is_reduce_only_sell`` fail-safe
        判定），其名义金额天然等于要减掉的既有仓位，不对应新增风险；与华鑫/CTP
        「平仓腿（降险）不过开仓类风控」先例一致。绝对数量上限仍拦程序 bug 级
        天文数字，因此保留。
        """
        # C-002 修复：ConfigManager 降级时拒绝所有交易（安全侧）
        if self._degraded:
            return self._deny(
                reason=(
                    "FatFingerGuard 配置降级：多项保护已失效，"
                    "拒绝交易以保护资金安全。请检查 ConfigManager 和风控配置"
                ),
                guard_name=self._guard_name,
                severity="violation",
            )

        # 数量基础 sanity(非法数量 + abs_max_qty 绝对天花板):唯一权威实现
        # _abs_qty_violation,本块(经 risk_pipeline)与 check_abs_qty(经 CTP 执行链)共用。
        _aq = self._abs_qty_violation(quantity)
        if _aq is not None:
            return _aq

        # 下单价 / 净值非有限值 sanity(动态审计 D6 修复):NaN / inf 输入 fail-closed
        # deny,与 _abs_qty_violation 哲学对齐。原 nav_ratio 分支不校验 isfinite,使
        # NaN / inf 静默绕过占比风控(fail-open,见 test_audit_fat_finger_nav_nonfinite_failopen)。
        _pn = self._price_nav_violation(price, nav)
        if _pn is not None:
            return _pn

        if (
            not reduce_only
            and self._max_notional > 0
            and price is not None
            and price > 0
            and math.isfinite(price)
        ):
            notional = quantity * price
            if notional > self._max_notional:
                return self._deny(
                    reason=(
                        f"订单名义金额 {notional:,.0f} 超过上限 "
                        f"{self._max_notional:,.0f}，请确认是否正确"
                    ),
                    guard_name=self._guard_name,
                )

        if not reduce_only and self._max_nav_ratio > 0 and nav is not None:
            # A3-RF-2 修复 (audit/glm52-fleet-risk_funds-20260620): nav 非 finite →
            # deny (fail-closed). nav=None 仍放行 (设计意图: 资金未就绪让 DLG/EPG/NEG
            # 兜底), 但 nav=NaN/Inf 是数据损坏 — NaN>0=False 跳过 nav_ratio 检查 (fail-open
            # 放行乌龙指), Inf 使 nav_ratio 永远=0 (任何乌龙指都放行). 防御纵深: 即使
            # PA.get_total_equity 已 fail-closed 返回 None, FFG 层也独立挡 NaN/Inf.
            if not math.isfinite(nav):
                return self._deny(
                    reason=(
                        f"nav 非有限值 (nav={nav})，无法计算订单占净值比例，"
                        "疑似资金数据损坏，拒绝交易 (fail-closed)"
                    ),
                    guard_name=self._guard_name,
                    severity="violation",
                )
            if nav <= 0:
                # J3-01 (J3 初筛 2026-09-22): nav 有限但 ≤0 (0/负净值) 时下方
                # `nav > 0` 判据静默跳过占净值比检查 —— 与 A3-RF-2 修的 NaN/Inf
                # 同为「真值异常不可见」。方向维持跳过 (净值无意义时不做比值判定,
                # 让 DLG/EPG/NEG 兜底), 但必须 WARNING 可见, 不得静默。
                self._logger.warning(
                    "FatFingerGuard: nav=%s ≤ 0 (资金数据异常), 跳过订单占净值比例检查 "
                    "(nav_ratio 检查仅对 nav>0 有意义); 请核实 Portfolio/NAV 数据源",
                    nav,
                )
            if nav > 0 and price is not None:
                # A3-RF-2 同根 (audit 2026-06-21): price 非 finite → deny (fail-closed),
                # 镜像上面 nav 的 isfinite 防御 (#1268 同根扫描遗漏的姊妹缺陷)。price=NaN →
                # nav_ratio=NaN, NaN>阈值=False 跳过 deny (放行乌龙指); price=-Inf 同理放行。
                # 注意**不能**照抄 notional 块 (上方 isfinite(price) 进入条件) —— 那会使
                # price=+Inf 从「+Inf>阈值→deny」退化成「跳过→放行」(反向有害, Opus-4.8
                # 审计 PR#1175 已识别)。须用显式 deny 才能同时挡 NaN/-Inf 且保留 +Inf 拦截。
                if not math.isfinite(price):
                    return self._deny(
                        reason=(
                            f"price 非有限值 (price={price})，无法计算订单占净值比例，"
                            "疑似行情数据损坏，拒绝交易 (fail-closed)"
                        ),
                        guard_name=self._guard_name,
                        severity="violation",
                    )
                notional = quantity * price
                nav_ratio = notional / nav
                if nav_ratio > self._max_nav_ratio:
                    return self._deny(
                        reason=(
                            f"订单金额占净值比例 {nav_ratio:.2%} 超过上限 "
                            f"{self._max_nav_ratio:.2%}，请确认是否正确"
                        ),
                        guard_name=self._guard_name,
                    )

        # 涨跌停穿越硬拒(§11 D，D-fix F4 收敛到期货):逻辑唯一权威源 =
        # _price_limit_violation(详见该方法 docstring 的 A 股/期货分层 + 取价/兜底约束)。
        # 本块经 huaxin risk_pipeline(Layer 4)触达;CTP 执行链经 check_price_limit
        # (§11 #5「另一半」)触达**同一**权威实现(authority_sources.md #1 唯一实现)。
        _pl = self._price_limit_violation(instrument_id, price)
        if _pl is not None:
            return _pl

        window = list(self._history.get(instrument_id, ()))
        if instrument_id in self._history:
            import time as _time

            self._last_access[instrument_id] = _time.monotonic()

        # 2026-12-07（审计 P2-1）：reduce_only 单的数量已由持仓证明（调用方
        # fail-safe 判定），历史基线/中位数两条「数量异常」防线同样不再适用；
        # 配置降级、绝对数量上限、非有限值、涨跌停等仍在上方照常执行。
        if not reduce_only:
            if not window or len(window) < self._min_samples:
                if self._strict_on_insufficient:
                    return self._deny(
                        reason=(
                            f"标的 {instrument_id} 历史数据不足（{len(window)}/{self._min_samples}），"
                            "无法评估是否异常，需要二次确认"
                        ),
                        guard_name=self._guard_name,
                    )
                return GuardResult(
                    allowed=True,
                    reason=f"标的 {instrument_id} 历史数据不足（{len(window)}/{self._min_samples}），"
                    "样本不足但已放行",
                    guard_name=self._guard_name,
                    severity="ok",
                )

            median = self._median(window)
            if median <= 0:
                return GuardResult(
                    allowed=True,
                    reason="通过",
                    guard_name=self._guard_name,
                    severity="ok",
                )

            ratio = quantity / median
            if ratio > self._multiplier:
                return self._deny(
                    reason=(
                        f"订单数量 {quantity:,.0f} 是正常水平（中位数 {median:,.0f}）的 "
                        f"{ratio:.1f}x，超过 {self._multiplier:.0f}x 阈值，请二次确认"
                    ),
                    guard_name=self._guard_name,
                )

        return GuardResult(
            allowed=True,
            reason="通过",
            guard_name=self._guard_name,
            severity="ok",
        )

    def check(
        self,
        instrument_id: str,
        quantity: float,
        *,
        price: float | None = None,
        nav: float | None = None,
        reduce_only: bool = False,
    ) -> GuardResult:
        """检查订单是否触发 fat-finger 保护 (GuardResult).

        P01 收敛: 返回 GuardResult 替代 tuple[bool, str].

        ``reduce_only``（2026-12-07 现场）：可证明的平仓/减仓 SELL 传 True，
        跳过开仓类防线（``max_notional`` / ``max_nav_ratio`` / 历史样本不足
        strict 拒 / 中位数倍数）；配置降级、绝对数量上限、非有限值、涨跌停
        照常。判据在调用方 fail-safe 生成（无法证明减仓即 False）。

        Returns
        -------
        GuardResult
            result.allowed=True 表示订单正常;
            result.allowed=False 表示需要二次确认，result.reason 含人类可读原因.
        """
        with self._lock:
            return self._do_check(
                instrument_id, quantity, price=price, nav=nav, reduce_only=reduce_only
            )

    def check_price_limit(self, instrument_id: str, price: float | None) -> GuardResult:
        """仅做涨跌停穿越校验(§11 D #5「另一半」:期货穿涨跌停接入 CTP 执行链)。

        供**不经 huaxin risk_pipeline** 的执行链(CTP ``_submit_order``)逐单 pre-trade
        直调。期货涨跌停逻辑(:meth:`_price_limit_violation`)在 #438/D-fix 已就位,但
        只在 :meth:`_do_check` 内被调,而 ``_do_check`` 仅经 huaxin risk_pipeline
        (Layer 4 FatFinger)触达 —— 期货走独立 CTP 执行链、不经该 pipeline,故期货穿
        涨跌停硬拒此前**不可达**。本方法补「另一半」:让 CTP 执行链单独触发涨跌停校验,
        复用同一权威实现(authority_sources.md #1)。

        **只校验涨跌停维度**,不碰数量 / 历史窗口维度:后者需 :meth:`record` 积累基线
        + ``strict_on_insufficient`` 语义,期货数量基准(改手数)是 §11 #6 另一块工作;
        若在此调全量 :meth:`check`,期货无历史样本会被 ``strict_on_insufficient`` 拒掉
        每一笔单。不持锁(``_price_limit_violation`` 纯只读)。

        审计修复(GLM-5.1): 降级模式下同样拒绝,与 _do_check 保持一致(安全侧)。

        Returns
        -------
        GuardResult
            ``allowed=False`` 表示穿涨跌停(乌龙指)拒单;``allowed=True`` 表示通过 /
            不适用(非期货 / 无价 / limit 缺失停牌)。
        """
        # 审计修复(GLM-5.1): 降级模式下拒绝所有交易(安全侧),与 _do_check 一致
        if self._degraded:
            return self._deny(
                reason="FatFingerGuard 配置降级：多项保护已失效，拒绝交易以保护资金安全。",
                guard_name=self._guard_name,
                severity="violation",
            )
        # 动态审计 D7 独立审计补漏：CTP 执行链不经 _do_check → _price_nav_violation
        # 不可达，非有限 price（NaN/inf）经 check_price_limit 放行（fail-open）。
        # 补「另一半」：与 _do_check 同口径对非有限 price fail-closed deny。
        _pn = self._price_nav_violation(price, None)
        if _pn is not None:
            return _pn
        violation = self._price_limit_violation(instrument_id, price)
        if violation is not None:
            return violation
        return GuardResult(
            allowed=True,
            reason="通过",
            guard_name=self._guard_name,
            severity="ok",
        )

    def check_abs_qty(self, quantity: float) -> GuardResult:
        """仅做绝对数量上限(``abs_max_qty``)+ 非法数量校验(§11 #6 残留:CTP 数量 sanity)。

        供**不经 huaxin risk_pipeline** 的执行链(CTP ``_submit_order``)逐单 pre-trade
        直调,补 CTP 此前「只调 :meth:`check_price_limit`、完全无数量 sanity」的缺口。

        **不调全量 :meth:`check`** 的原因同 :meth:`check_price_limit`:full check 含历史
        中位数 / ``strict_on_insufficient`` 维度,期货无历史样本会被拒掉每一笔单。本方法
        只取 ``abs_max_qty`` 这道**绝对天花板**(拦程序 bug 级天文数字下单),复用同一权威
        实现 :meth:`_abs_qty_violation`(authority_sources.md #1),与 :meth:`check_price_limit`
        同范式(partial check)。不持锁(``_abs_qty_violation`` 纯只读)。

        审计修复(GLM-5.1): 降级模式下同样拒绝,与 _do_check 保持一致(安全侧)。

        Returns
        -------
        GuardResult
            ``allowed=False``=数量非法(<=0 / 非有限)或超绝对上限(乌龙指);``allowed=True``=通过。
        """
        # 审计修复(GLM-5.1): 降级模式下拒绝所有交易(安全侧),与 _do_check 一致
        if self._degraded:
            return self._deny(
                reason="FatFingerGuard 配置降级：多项保护已失效，拒绝交易以保护资金安全。",
                guard_name=self._guard_name,
                severity="violation",
            )
        violation = self._abs_qty_violation(quantity)
        if violation is not None:
            return violation
        return GuardResult(
            allowed=True,
            reason="通过",
            guard_name=self._guard_name,
            severity="ok",
        )

    def check_tuple(
        self,
        instrument_id: str,
        quantity: float,
        *,
        price: float | None = None,
        nav: float | None = None,
    ) -> tuple[bool, str]:
        """向后兼容接口: 返回 tuple[bool, str].

        推荐新代码使用 ``check()`` + GuardResult 代替.
        """
        result = self.check(instrument_id, quantity, price=price, nav=nav)
        return result.to_tuple()

    def get_stats(self, instrument_id: str) -> dict[str, Any]:
        with self._lock:
            window = list(self._history.get(instrument_id, []))

        if not window:
            return {
                "instrument_id": instrument_id,
                "sample_count": 0,
                "median": 0,
                "min": 0,
                "max": 0,
                "threshold_multiplier": self._multiplier,
                "threshold_abs_max": self._abs_max_qty,
            }

        sorted_vals = sorted(window)
        return {
            "instrument_id": instrument_id,
            "sample_count": len(window),
            "median": self._median(window),
            "min": sorted_vals[0],
            "max": sorted_vals[-1],
            "threshold_multiplier": self._multiplier,
            "threshold_abs_max": self._abs_max_qty,
        }

    def clear(self, instrument_id: str | None = None) -> None:
        with self._lock:
            if instrument_id is not None:
                self._history.pop(instrument_id, None)
                self._last_access.pop(instrument_id, None)
            else:
                self._history.clear()
                self._last_access.clear()

    # ── 快照接口（R8 工程债三项设计稿 §1，wiring 的 get_state/set_state 对） ──

    def get_state(self) -> dict[str, Any]:
        """捕获滚动窗口样本与降级标志（JSON-able）.

        状态面（设计稿 §1.2）：滚动窗口样本 deque + 降级标志；静态配置
        （multiplier/limits 等 configs 来源）不入。注意样本形态是
        ``instrument_id → 数量样本列表``（按条数截窗，无时间戳/价格）——
        设计稿草案的 ``(ts, price)`` 对形态与实现不符，以实现为准。
        ``_last_access`` / ``_recent_record_timestamps`` 为 monotonic 时基，
        跨进程无意义，不入快照。
        """
        with self._lock:
            return {
                "schema": "fat_finger_guard.v1",
                "history": {k: list(v) for k, v in self._history.items()},
                "degraded": self._degraded,
            }

    def set_state(self, data: dict[str, Any]) -> None:
        """恢复快照；monotonic 时基字段重置为干净基线.

        快照损坏（非 dict / history 非法）→ ValueError（由 wiring 按
        「其余守卫恢复失败=告警降级」分级处置，设计稿 §1.5c）。
        """
        if not isinstance(data, dict):
            raise ValueError(f"FatFingerGuard.set_state 快照非 dict: {data!r}")
        raw_history = data.get("history")
        if raw_history is None:
            raw_history = {}
        if not isinstance(raw_history, dict):
            raise ValueError("FatFingerGuard.set_state history 非法（须为 dict）")
        try:
            history: dict[str, list[float]] = {
                str(k): [float(x) for x in v] for k, v in raw_history.items()
            }
        except (TypeError, ValueError, OverflowError) as e:
            raise ValueError(f"FatFingerGuard.set_state 样本反序列化失败: {e}") from e
        # 恢复与 record 共用有限正数量契约；全部验证后再原子替换现有状态。
        if any(
            not math.isfinite(sample) or sample <= 0
            for samples in history.values()
            for sample in samples
        ):
            raise ValueError("FatFingerGuard.set_state 样本非法（须为有限正数）")
        with self._lock:
            self._history = defaultdict(list, history)
            # 旧快照不能清除本次启动依据当前配置判定的降级拒单。
            # 既有降级锁仍保留；解除路径 = _on_config_changed 热更，或下方按
            # 当前配置重评（仅当配置已健康时）。
            self._degraded = self._degraded or bool(data.get("degraded", False))
            # J3-B3 FFG-B3-02（2026-09-28）：or-latch 粘滞收口 —— 快照拍于配置
            # 瞬时降级期（degraded=True）而恢复时配置已健康时，原实现无条件
            # 保留 latch（重启也解不开，唯一解除路径是 3 个热更事件）。按当前
            # 配置重评（与 _on_config_changed 权威口径逐字一致）：当前健康则
            # 解除；仍降级则保留（or 语义不放松）。
            if self._degraded:
                degraded_count = sum(
                    1
                    for v in [self._abs_max_qty, self._max_notional, self._max_nav_ratio]
                    if v <= 0
                )
                if degraded_count < 2:
                    self._degraded = False
                    self._logger.info(
                        "FatFingerGuard.set_state: 快照带降级 latch 但当前配置健康，"
                        "按当前配置重评后解除降级 (abs_max_qty=%s, max_notional=%s, max_nav_ratio=%s)",
                        self._abs_max_qty,
                        self._max_notional,
                        self._max_nav_ratio,
                    )
            # monotonic 时基字段：跨进程无意义，恢复为干净基线
            self._last_access = {}
            self._recent_record_timestamps = []


# ── 单例管理 ───────────────────────────────────────────────────

from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_raw_get, _shutdown_raw = threadsafe_lazy_with_shutdown(lambda: FatFingerGuard())


def get_fat_finger_guard() -> FatFingerGuard:
    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        if ctx is not None and getattr(ctx, "fat_finger_guard", None) is not None:
            return ctx.fat_finger_guard  # type: ignore[return-value]
    except ImportError:
        logger.debug("engine_context 不可导入，回落模块级 fat_finger_guard 单例", exc_info=True)
        pass
    return _raw_get()


def reset_fat_finger_guard() -> None:
    _shutdown_raw()


__all__ = [
    "FatFingerGuard",
    "get_fat_finger_guard",
    "reset_fat_finger_guard",
]
