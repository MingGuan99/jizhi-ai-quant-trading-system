"""CtpMarginGuard — CTP 期货开仓保证金硬门槛(§11 期货风控 A 第一刀).

期货是**保证金交易**:开仓只需缴纳合约名义价值的一定比例(保证金率)作为履约
担保。A 股的风控 guard(``net_exposure_guard`` / ``daily_loss_guard`` /
``engine_position_guard``)全是**全额现金**假设,套到期货会把"开 1 手 IF
(名义 ≈¥105 万)"误判成"需要 ¥105 万现金",与真实占用(约 ¥16 万)差一个数量级。
本 guard 补上期货特有的**开仓保证金校验**::

    required_margin = notional_value(qty, price) × margin_rate
    放行条件:           required_margin ≤ available_cash(账户可用资金)

**为何不直接用 NT ``MarginAccount.calculate_margin_init``**:NT 的
``StandardMarginModel`` 公式正是 ``notional_value × instrument.margin_init``,但
``CtpInstrumentProvider``(#417)构造的 ``FuturesContract`` ``margin_init=0``
(CTP ``InstrumentField`` 不带保证金率,留 ``ReqQryInstrumentMarginRate`` / 静态
配置)→ NT 算出来恒为 0,失效。故本 guard **复用 NT 的 ``notional_value``**
(合约乘数内建、与下单精度一致)算名义价值,再乘以**来自静态配置的保证金率**
(``ctp.margin_rate_default``,保守默认 0.15)——复刻 NT 的公式、只把费率来源换成
配置,不重造名义价值计算的轮子(authority_sources:复用优先)。

**fail-closed(真金白银,算不出就拒)**:缺合约 / 缺可用资金 / 保证金率非法
(须 ∈ (0,1])/ ``notional_value`` 抛异常 / 手数或价格 ≤ 0,一律 **deny**,绝不
放行一笔无法核算保证金的开仓单。资金计算**全程 ``Decimal``**(禁 float)。

**开 / 平语义**:保证金只在**开仓**时占用,平仓是释放。一笔 NT 报单经
``CtpPositionLedger.plan_offsets`` 可拆成"平仓腿 + 开仓腿",**只有开仓腿占保证金**。
本 guard 用 ``is_open`` 形参表达:``is_open=False``(平仓腿)直接放行;
``is_open=True``(默认,最保守)才校验。**拆腿与逐腿调用由注入点负责**(见下)。

**第一刀边界(本模块)**:纯 ``AbstractGuard`` 子类,**不碰** ``execution.py``、
不依赖 ``CtpExecState`` / ``CtpPositionLedger``、**不 import** ``nautilus_trader``
(靠鸭子类型调用传入 ``instrument`` 的 ``notional_value``)。``available_cash`` /
``margin_rate`` / 开仓手数全由**调用方**传入。**注入** ``CtpExecutionClient.
_submit_order``(逐腿按 ``offset`` 传 ``is_open`` + 从 ``trading_account`` 取可用
资金 + 注入失败 fail-fast)是 §11 的下一刀,留待 ``execution.py`` 不热时做。

多空净敞口 × 乘数、空头均价 PnL 等是 §11 后续切片(改共享 ``NetExposureGuard``
复用其 ``position_tracker``,危险步,串行做),不在本第一刀范围。
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.guard_result import GuardResult

# 保证金率合法区间 (0, 1]:≤0 无意义;>1 说明配置错误(保证金不会超过名义价值全额)。
_MIN_MARGIN_RATE = Decimal(0)
_MAX_MARGIN_RATE = Decimal(1)

_VALID_SIDES = frozenset({"BUY", "SELL"})


class CtpMarginGuard(AbstractGuard):
    """CTP 期货开仓保证金硬门槛守卫(线程安全,继承 ``AbstractGuard``)。"""

    _guard_name: str = "ctp_margin"

    def __init__(
        self,
        *,
        margin_rate: Any = None,
        enabled: bool | None = None,
    ) -> None:
        super().__init__()
        # enabled:显式参数优先,否则取 config(默认 True —— CTP 通道一旦启用即校验保证金)。
        self._enabled: bool = (
            bool(enabled)
            if enabled is not None
            else self._cfg.get_bool("ctp.margin_guard.enabled", True)
        )
        # 默认保证金率:显式参数优先,否则取 config(默认 0.15)。非法值 __init__ 即 fail-fast。
        raw_rate = (
            margin_rate
            if margin_rate is not None
            else self._cfg.get_decimal("ctp.margin_rate_default", "0.15")
        )
        coerced = self._coerce_rate(raw_rate)
        if coerced is None:
            raise ValueError(f"CtpMarginGuard 默认保证金率非法(须 ∈ (0,1]):{raw_rate!r}")
        self._default_margin_rate: Decimal = coerced

        self._cfg.subscribe("ctp.margin_guard.enabled", self._on_enabled_changed)
        self._cfg.subscribe("ctp.margin_rate_default", self._on_margin_rate_changed)
        self._logger.info(
            "CtpMarginGuard 已就绪 | enabled=%s default_margin_rate=%s",
            self._enabled,
            self._default_margin_rate,
        )

    # ── 检查(调用时已持 self._lock) ─────────────────────────────
    def _do_check(
        self,
        *,
        instrument: Any = None,
        side: Any = None,
        quantity: Any = None,
        price: Any = None,
        available_cash: Any = None,
        margin_rate: Any = None,
        is_open: bool = True,
    ) -> GuardResult:
        """开仓保证金校验。

        Parameters
        ----------
        instrument : Instrument
            NT 合约(须含 ``notional_value(quantity, price)``;期货乘数内建)。
        side : OrderSide | str
            买卖方向(``BUY`` / ``SELL``);用于审计 + 合法性 fail-closed。
        quantity : Quantity
            开仓手数(NT ``Quantity``;须 > 0)。
        price : Price
            委托价(NT ``Price``;须 > 0)。
        available_cash : Decimal | str | int | float
            账户可用资金(``CtpExecState.trading_account`` 的 Available;须非空)。
        margin_rate : Decimal | str | int | float, optional
            本笔保证金率;缺省用 ``ctp.margin_rate_default``。须 ∈ (0,1]。
        is_open : bool, default True
            是否开仓腿。``False``(平仓)不占保证金 → 直接放行。
        """
        gn = self._guard_name
        if not self._enabled:
            return self._warn("CtpMarginGuard 已禁用(ctp.margin_guard.enabled=false),放行", gn)

        # 平仓腿不占用保证金(释放),直接放行。**严格判 `is False`**:仅当调用方显式传
        # is_open=False(平仓)才放行;None / 其它非 True 值一律按开仓校验(fail-closed,
        # 防注入点漏传 / 误传 None 绕过保证金硬门槛)。
        if is_open is False:
            return self._allow(gn, {"is_open": False, "reason": "平仓不占用保证金"})

        # ── fail-closed 入参校验 ──
        if instrument is None:
            return self._deny("缺合约,无法计算名义价值/保证金", gn, severity="error")

        side_name = _normalize_side(side)
        if side_name not in _VALID_SIDES:
            return self._deny(f"非法买卖方向 side={side!r}(须 BUY/SELL)", gn, severity="error")

        qty_dec = _to_decimal(quantity)
        if qty_dec is None or qty_dec <= 0:
            return self._deny(f"非法开仓手数 quantity={quantity!r}(须 > 0)", gn, severity="error")

        px_dec = _to_decimal(price)
        if px_dec is None or px_dec <= 0:
            return self._deny(f"非法委托价 price={price!r}(须 > 0)", gn, severity="error")

        cash_dec = _to_decimal(available_cash)
        if cash_dec is None:
            return self._deny(
                f"缺可用资金 available_cash={available_cash!r},无法校验保证金",
                gn,
                severity="error",
            )

        rate = (
            self._coerce_rate(margin_rate) if margin_rate is not None else self._default_margin_rate
        )
        if rate is None:
            return self._deny(
                f"非法保证金率 margin_rate={margin_rate!r}(须 ∈ (0,1])",
                gn,
                severity="error",
            )

        # ── 名义价值(复用 NT,乘数内建)→ 保证金 ──
        try:
            notional_money = instrument.notional_value(quantity, price)
            notional = (
                notional_money.as_decimal()
                if hasattr(notional_money, "as_decimal")
                else Decimal(str(notional_money))
            )
        except Exception as exc:
            return self._deny(
                f"名义价值计算失败(instrument.notional_value 异常):{exc}",
                gn,
                severity="error",
            )
        if notional <= 0:
            return self._deny(f"名义价值非正 notional={notional}", gn, severity="error")

        required_margin = notional * rate
        details = {
            "instrument": _instrument_id(instrument),
            "side": side_name,
            "quantity": str(qty_dec),
            "price": str(px_dec),
            "notional": str(notional),
            "margin_rate": str(rate),
            "required_margin": str(required_margin),
            "available_cash": str(cash_dec),
        }

        if required_margin > cash_dec:
            self._audit("开仓保证金不足拒单", details)
            return self._deny(
                f"开仓保证金不足:需 ¥{required_margin} > 可用 ¥{cash_dec}"
                f"(名义 ¥{notional} × 费率 {rate})",
                gn,
                severity="violation",
                details=details,
            )
        return self._allow(gn, details)

    # ── config 热更新(回调签名 (key, old, new),见 ConfigManager.subscribe) ──
    def _on_enabled_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        val = _coerce_bool(new_value)
        with self._lock:
            self._enabled = val
        self._logger.info("CtpMarginGuard enabled 更新为 %s", val)

    def _on_margin_rate_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        rate = self._coerce_rate(new_value)
        if rate is None:
            self._logger.warning(
                "CtpMarginGuard 收到非法 ctp.margin_rate_default=%r,保持 %s",
                new_value,
                self._default_margin_rate,
            )
            return
        with self._lock:
            self._default_margin_rate = rate
        self._logger.info("CtpMarginGuard default_margin_rate 更新为 %s", rate)

    @staticmethod
    def _coerce_rate(value: Any) -> Decimal | None:
        """保证金率 → Decimal 并校验 ∈ (0,1];非法返回 None。"""
        dec = _to_decimal(value)
        if dec is None or dec <= _MIN_MARGIN_RATE or dec > _MAX_MARGIN_RATE:
            return None
        return dec


def _to_decimal(value: Any) -> Decimal | None:
    """安全转 Decimal:支持 NT 对象(as_decimal)/ str / int / float;失败返回 None。

    资金计算全程 Decimal(禁 float);float 入参先转 str 再入 Decimal,避免二进制误差。
    **非有限值(NaN / ±Infinity)一律归一为 None** —— ``Decimal('NaN')`` 参与有序比较
    (``<=`` / ``>``)会 signal ``InvalidOperation`` 抛异常,使 fail-closed 退化成崩溃;
    资金 / 手数 / 价格 / 费率本就不接受非有限值,归 None 让调用链走 deny(真机 NaN 实测坐实)。
    """
    if value is None:
        return None
    try:
        if isinstance(value, Decimal):
            dec = value
        elif hasattr(value, "as_decimal"):
            dec = value.as_decimal()
        else:
            dec = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError, ArithmeticError):
        return None
    return dec if dec.is_finite() else None


def _coerce_bool(value: Any) -> bool:
    """config 回调值 → bool(BOOL key 经 schema 转换通常已是 bool,防御性兜底)。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return bool(value)


def _normalize_side(side: Any) -> str:
    """NT OrderSide / str → 大写名称(BUY/SELL);无法识别返回 ""。"""
    if side is None:
        return ""
    name = getattr(side, "name", None)
    text = str(name) if name is not None else str(side)
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text.upper()


def _instrument_id(instrument: Any) -> str:
    iid = getattr(instrument, "id", None)
    if iid is not None:
        return str(getattr(iid, "value", iid))
    return str(instrument)


__all__ = ["CtpMarginGuard"]
