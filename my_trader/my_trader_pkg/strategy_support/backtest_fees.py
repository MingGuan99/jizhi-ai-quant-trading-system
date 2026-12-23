"""回测费用：NT 引擎内费用模型与成交费用估算的唯一实现（AUD-20261218 K-05a / M-08）.

费用口径
--------
全部费率来自 ``configs/commission.CommissionManager``（实盘同源，禁止另建费率表）：

- 佣金：按券种费率（或请求 ``venue_config.commission_rate`` 覆盖），逐笔成交不足最低
  佣金按最低收（股票 / ETF 5 元，债券 / 可转债 1 元）；
- 印花税：仅股票卖出单边；按**成交日**分段（2023-08-28 起 0.5‰，之前 1‰，见
  ``commission.stamp_tax_rate_on``）；请求显式给 ``stamp_tax`` 时按该常数税率；
- 过户费：仅沪市股票（深市 / 北交所含在佣金内），基金 / 债券 / 可转债免收。

``AShareBacktestFeeModel`` 把以上三项一次性计入 NT 成交的 ``commission``，由引擎从撮合
现金中扣减；结果层不再从净值曲线二次扣减（``collect_results`` 据
``VenueFeeRates.engine_fee_instruments`` 识别）。成交日取委托最近事件时间的北京日期；
次日开盘假设下 K 线标签日比真实成交日早一个交易日，只在 2023-08-28 前一个交易日的
委托上多算半档印花税（偏保守）。

逐笔最低佣金：NT 按成交逐笔计费，部分成交的委托每笔各按最低佣金判定；最低佣金只在单笔
成交额低于 2 万元（万 2.5 费率）时生效，成交量约束（K-05b）产生的部分成交通常远高于此。
"""

from __future__ import annotations

import datetime as _dt
import functools
import logging as _logging
import math as _math
from decimal import Decimal
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

_logger = _logging.getLogger(__name__)


class VenueFeeRates(dict[str, float]):
    """venue 装配结果：旧口径「原生印花税率」映射 + 已由引擎计全费用的标的集合.

    映射部分保持历史合同（``{标的: 引擎内印花税率}``，供只在引擎里收印花税的旧装配使用）；
    ``engine_fee_instruments`` 列出 venue 费用模型为 ``AShareBacktestFeeModel`` 的标的 ——
    这些标的的佣金、印花税、过户费都已进撮合现金，结果层不得再扣。
    """

    def __init__(self, *args: Any, engine_fee_instruments: set[str] | None = None) -> None:
        super().__init__(*args)
        self.engine_fee_instruments: set[str] = set(engine_fee_instruments or ())

    def merge(self, other: dict[str, float]) -> None:
        self.update(other)
        self.engine_fee_instruments |= getattr(other, "engine_fee_instruments", set())


def fee_trade_date(ts_ns: int) -> _dt.date:
    """成交时间戳（纳秒）→ 北京交易日期（印花税分段用）。"""
    return _dt.datetime.fromtimestamp(int(ts_ns) / 1_000_000_000, CN_TZ).date()


def _optional_rate(value: Any) -> float | None:
    """请求费率覆盖：缺省 / 0 / 非有限值视为未覆盖（沿用 CommissionManager）。"""
    try:
        rate = float(value) if value is not None else 0.0
    except (TypeError, ValueError):
        rate = 0.0
    return rate if _math.isfinite(rate) and rate > 0.0 else None


def a_share_fill_fees(
    instrument_id: str,
    side: str,
    quantity: float,
    price: float,
    trade_date: _dt.date | None,
    *,
    commission_rate: float | None = None,
    stamp_tax: float | None = None,
) -> tuple[float, float, float]:
    """单笔成交的 ``(佣金, 印花税, 过户费)``（CNY，各自按分取整）。"""
    from my_trader_pkg.configs.commission import STAMP_TAX_EXEMPT_CLASSES, get_commission_manager

    turnover = float(quantity) * float(price)
    if not (_math.isfinite(turnover) and turnover > 0.0):
        return 0.0, 0.0, 0.0
    inst_class, market_id = classify_backtest_instrument(instrument_id)
    mgr = get_commission_manager()
    rate, minimum = mgr.get_rate(inst_class)
    if commission_rate is not None:
        rate = commission_rate
    commission = max(round(turnover * rate, 2), minimum)
    if stamp_tax is None:
        stamp = mgr.estimate_stamp_tax(turnover, side, inst_class, trade_date)
    elif side.upper() == "SELL" and inst_class not in STAMP_TAX_EXEMPT_CLASSES:
        stamp = round(turnover * stamp_tax, 2)
    else:
        stamp = 0.0
    transfer = mgr.estimate_transfer_fee(turnover, market_id, inst_class)
    return float(commission), float(stamp), float(transfer)


def make_a_share_fee_model(commission_rate: Any = None, stamp_tax: Any = None) -> Any:
    """构造 venue 费用模型；``stamp_tax`` 非法 fail-closed（``BacktestConfigRejected``）。"""
    model_cls = a_share_fee_model_class()
    return model_cls(_optional_rate(commission_rate), _normalize_stamp_tax_rate(stamp_tax))


@functools.cache
def a_share_fee_model_class() -> type:
    """``AShareBacktestFeeModel`` 类（依赖 NT，首次使用时构造，模块导入不加载 NT）。"""
    from nautilus_trader.execution import FeeModel
    from nautilus_trader.model import Money, OrderSide

    class AShareBacktestFeeModel(FeeModel):
        """A 股回测费用模型：佣金 + 分段印花税 + 过户费一次计入 NT ``commission``。"""

        def __init__(self, commission_rate: float | None, stamp_tax: float | None) -> None:
            self.commission_rate = commission_rate
            self.stamp_tax = stamp_tax

        def fill_fees(self, order: Any, fill_quantity: Any, fill_px: Any) -> tuple[float, ...]:
            return a_share_fill_fees(
                str(order.instrument_id),
                "SELL" if order.side == OrderSide.SELL else "BUY",
                float(fill_quantity.as_decimal()),
                float(fill_px.as_decimal()),
                fee_trade_date(order.ts_last),
                commission_rate=self.commission_rate,
                stamp_tax=self.stamp_tax,
            )

        def get_commission(
            self, order: Any, fill_quantity: Any, fill_px: Any, instrument: Any
        ) -> Any:
            parts = self.fill_fees(order, fill_quantity, fill_px)
            total = sum((Decimal(str(part)) for part in parts), Decimal(0))
            return Money.from_decimal(total, instrument.quote_currency)

        def get_commission_with_context(
            self,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
            _underlying_px: Any = None,
        ) -> Any:
            return self.get_commission(order, fill_quantity, fill_px, instrument)

    return AShareBacktestFeeModel


def classify_backtest_instrument(instrument_id: str) -> tuple[str, str]:
    """标的 → ``(券种, market_id)``：沿用实盘 ``_classify_instrument``，失败走前缀回退。

    L15 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): ``ExchangeResolver.try_from_instrument_id``
    解析失败时按后缀兜底，且 ``.BJ`` 归北交所 (market_id="4")，不误划深市。
    L-02: 分类器不可用或失败时按代码前缀分类，不把 ETF/CB/BOND 一律当股票。
    """
    security_id = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
    resolver = None
    try:
        from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

        resolver = ExchangeResolver.try_from_instrument_id(instrument_id)
    except ImportError as exc:
        _logger.warning("ExchangeResolver 不可用: %s，使用后备逻辑", exc)
    if resolver is not None:
        market_id = resolver.market_id
    elif instrument_id.endswith((".SH", ".XSHG", ".SSE")):
        market_id = "1"
    elif instrument_id.endswith((".BJ", ".XBJS", ".BSE", ".BJE")):
        market_id = "4"
    else:
        market_id = "2"
    try:
        from my_trader_pkg.adapters.common.execution_shared import _classify_instrument

        inst_class = str(_classify_instrument(security_id, market_id))
    except Exception as exc:
        inst_class = _fallback_classify_instrument(security_id, market_id == "1", market_id)
        _logger.warning(
            "回测费用估算：_classify_instrument 调用失败，回退到 inst_class=%s security_id=%s "
            "market_id=%s exc=%s",
            inst_class,
            security_id,
            market_id,
            exc,
        )
    return inst_class, market_id


def _estimate_backtest_fee_breakdown(
    price: float,
    qty: float,
    side: str,
    instrument_id: str,
    trade_date: _dt.date | None = None,
) -> tuple[float, float, float]:
    """按实盘同源费率返回 ``(总额, 印花税, 过户费)``。

    C-03 收敛（2026-05-07）：复用 ``configs/commission.CommissionManager``，不硬编码费率。
    BUG-H2-301 (2026-08-17): 拆分返回值，调用方只补扣尚未进入 NT 的税费残差。
    K-05a：给 ``trade_date`` 时印花税按成交日分段（与引擎内 ``AShareBacktestFeeModel``
    同一函数）；缺省沿用现行税率（历史两参调用不变）。

    - ``总额`` = ``estimate_total``（佣金 + 印花税 + 过户费, 与实盘同规则）;
    - 异常时退回 ``(0.0, 0.0, 0.0)`` 并记录 WARNING；CommissionManager 未就绪时提前返回 0.
    """
    try:
        from my_trader_pkg.configs.commission import get_commission_manager
    except Exception as exc:
        _logger.warning(
            f"回测费用估算：CommissionManager 不可用，"
            f"返回 0 费用 instrument_id={instrument_id} exc={exc}"
        )
        return 0.0, 0.0, 0.0
    turnover = price * qty
    if turnover <= 0:
        return 0.0, 0.0, 0.0
    inst_class, market_id = classify_backtest_instrument(instrument_id)
    try:
        mgr = get_commission_manager()
        if not mgr.is_ready:
            _logger.warning(
                f"回测费用估算：CommissionManager 未完成初始化（费率表为空），"
                f"返回 0 费用 instrument_id={instrument_id}"
            )
            return 0.0, 0.0, 0.0
        total = float(mgr.estimate_total(turnover, side, inst_class, market_id))
        # 费率/税费口径全域专项 (2026-09-17): 过户费必须带券种。
        stamp_tax = float(mgr.estimate_stamp_tax(turnover, side, inst_class))
        transfer_fee = float(mgr.estimate_transfer_fee(turnover, market_id, inst_class))
        if trade_date is not None:
            dated = float(mgr.estimate_stamp_tax(turnover, side, inst_class, trade_date))
            total, stamp_tax = round(total - stamp_tax + dated, 2), dated
        return total, stamp_tax, transfer_fee
    except Exception as exc:
        _logger.warning(
            f"回测费用估算：CommissionManager 操作异常，"
            f"返回 0 费用 instrument_id={instrument_id} turnover={turnover} exc={exc}"
        )
        return 0.0, 0.0, 0.0


def _estimate_backtest_fee_parts(
    price: float, qty: float, side: str, instrument_id: str
) -> tuple[float, float]:
    """保留历史二元合同：返回 ``(总额, 印花税 + 过户费)``。"""
    total, stamp_tax, transfer_fee = _estimate_backtest_fee_breakdown(
        price, qty, side, instrument_id
    )
    return total, min(stamp_tax + transfer_fee, total)


def _estimate_backtest_fee(price: float, qty: float, side: str, instrument_id: str) -> float:
    """单值费用估算（历史契约保留）：返回 ``_estimate_backtest_fee_parts`` 的总额."""
    return _estimate_backtest_fee_parts(price, qty, side, instrument_id)[0]


def _normalize_stamp_tax_rate(stamp_tax: float | None) -> float | None:
    """校验印花税率，并把零费率归一为未启用原生税费。"""
    from my_trader_pkg.strategy_support._backtest_helpers import BacktestConfigRejected

    if stamp_tax is None:
        return None
    try:
        stamp_rate = float(stamp_tax)
    except (TypeError, ValueError) as exc:
        raise BacktestConfigRejected(f"stamp_tax 必须为有限数值: {stamp_tax!r}") from exc
    if not _math.isfinite(stamp_rate) or not 0.0 <= stamp_rate <= 1.0:
        raise BacktestConfigRejected(f"stamp_tax 必须位于 [0, 1]: {stamp_tax!r}")
    return stamp_rate or None


def _commission_fee_model(
    commission_rate: float | None,
    currency: Any,
    stamp_tax: float | None = None,
) -> Any:
    """构造 NT 费用模型；A 股印花税只计入卖出成交的 NT commission。"""
    from nautilus_trader.execution import FeeModel, FixedFeeModel, MakerTakerFeeModel
    from nautilus_trader.model import Money, OrderSide

    try:
        rate = float(commission_rate or 0.0)
    except (TypeError, ValueError):
        rate = 0.0
    base_model: Any
    if not _math.isfinite(rate) or rate <= 0.0:
        base_model = FixedFeeModel(commission=Money(0, currency))
    else:
        decimal_rate = Decimal(str(rate))
        base_model = MakerTakerFeeModel(maker_rate=decimal_rate, taker_rate=decimal_rate)

    stamp_rate = _normalize_stamp_tax_rate(stamp_tax)
    if stamp_rate is None:
        return base_model

    class AShareStampDutyFeeModel(FeeModel):
        """组合既有佣金模型与卖出印花税，账户现金由 NT 统一扣减。"""

        def __init__(self, base: Any, rate: Decimal) -> None:
            self._base = base
            self._rate = rate

        def _with_stamp_duty(
            self,
            base_commission: Any,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
        ) -> Any:
            total = base_commission.as_decimal()
            if order.side == OrderSide.SELL:
                total += fill_quantity.as_decimal() * fill_px.as_decimal() * self._rate
            return Money(total, instrument.quote_currency)

        def get_commission(
            self,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
        ) -> Any:
            base_commission = self._base.get_commission(order, fill_quantity, fill_px, instrument)
            return self._with_stamp_duty(base_commission, order, fill_quantity, fill_px, instrument)

        def get_commission_with_context(
            self,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
            _underlying_px: Any = None,
        ) -> Any:
            base_commission = self._base.get_commission_with_context(
                order,
                fill_quantity,
                fill_px,
                instrument,
                _underlying_px=_underlying_px,
            )
            return self._with_stamp_duty(base_commission, order, fill_quantity, fill_px, instrument)

    return AShareStampDutyFeeModel(base_model, Decimal(str(stamp_rate)))


def _fallback_classify_instrument(security_id: str, is_sse: bool, market_id: str) -> str:
    """L-02 修复 (2026-07-16): 本地前缀分类回退逻辑.

    当 ``adapters.common.execution_shared._classify_instrument`` 不可用或调用失败时,
    旧实现把 ETF/CB/BOND 一律误分类为 STOCK, 导致回测费率/印花税与实盘漂移
    (ETF/CB/BOND 免印花税且佣金率不同). 此处按代码前缀正确分类, 与
    ``adapters.common.constants._classify_builtin`` 口径一致:

    - BSE 北交所: market_id="4" 或代码 8/9 开头 → ``BSE_STOCK``
    - CB 可转债: 11/12/13 前缀 → ``{SSE|SZSE}_CB``
    - ETF: 15/51/52/56/58 前缀 → ``{SSE|SZSE}_ETF``
    - BOND 债券: 01/02/03/011/012/013/018/019 前缀 → ``{SSE|SZSE}_BOND``
    - 其余按交易所默认为 STOCK
    """
    if not security_id:
        return "DEFAULT"
    # BSE 北交所股票
    if market_id == "4" or security_id.startswith(("8", "9")):
        return "BSE_STOCK"
    # CB 可转债: 11/12/13 前缀
    if security_id.startswith(("11", "12", "13")):
        return "SSE_CB" if is_sse else "SZSE_CB"
    # ETF: 15/51/52/56/58 前缀
    if security_id.startswith(("15", "51", "52", "56", "58")):
        return "SSE_ETF" if is_sse else "SZSE_ETF"
    # BOND 债券: 01/02/03 等前缀
    if security_id.startswith(("01", "02", "03", "011", "012", "013", "018", "019")):
        return "SSE_BOND" if is_sse else "SZSE_BOND"
    # 其余按交易所默认股票
    return "SSE_STOCK" if is_sse else "SZSE_STOCK"
