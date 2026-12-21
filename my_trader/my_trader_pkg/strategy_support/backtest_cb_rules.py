"""回测可转债特殊规则模块.

P-01 收敛 (2026-05-08): 佣金/印花税费率统一委托
``configs.commission.CommissionManager`` 权威源；旧硬编码费率与实盘
偏差 10 倍（如沪市可转债 0.0002 vs CommissionManager 0.00002），
导致回测费用严重失真。品种分类委托 ``trading_session.is_convertible_bond``
权威源，消除前缀规则漂移。

为回测引擎提供可转债专用交易规则：
  - 最小价格变动单位 0.001（A股为 0.01）
  - T+0 交易制度（当日买入可卖出）
  - 无印花税（仅佣金）
  - 上市首日有效竞价范围 ±30%
  - 盘中临停规则
  - 不同佣金费率

用法
----
::

    from backtest_cb_rules import classify_instrument_for_backtest, CBRules

    rules = classify_instrument_for_backtest(instrument_id)
    if rules.t_plus_0:
        print(f"可转债 T+0 交易: {instrument_id}")
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)


from my_trader_pkg.configs.commission import (
    STAMP_TAX_EXEMPT_CLASSES,
    _BSE_DEFAULT_RATE,
    _DEFAULT_RATE,
    _SSE_BOND_DEFAULT_RATE,
    _SSE_CB_DEFAULT_RATE,
    _STAMP_TAX_RATE,
    _SZSE_BOND_DEFAULT_RATE,
    _SZSE_CB_DEFAULT_RATE,
)

_FALLBACK_RATES: dict[str, float] = {
    "SSE_STOCK": _DEFAULT_RATE,
    "SZSE_STOCK": _DEFAULT_RATE,
    "SSE_CB": _SSE_CB_DEFAULT_RATE,
    "SZSE_CB": _SZSE_CB_DEFAULT_RATE,
    "SSE_ETF": _DEFAULT_RATE,
    "SZSE_ETF": _DEFAULT_RATE,
    "SSE_BOND": _SSE_BOND_DEFAULT_RATE,
    "SZSE_BOND": _SZSE_BOND_DEFAULT_RATE,
    "BSE_STOCK": _BSE_DEFAULT_RATE,
    "DEFAULT": _DEFAULT_RATE,
}

# 费率/税费口径全域专项 (2026-09-17): 豁免集**引用权威源同一对象**, 不再自建副本。
# 旧实现自建 frozenset 且与权威源漏项不一致 (权威源漏 ETF) ⇒ 口径倒挂:
# CommissionManager 可用时走权威源 (误收 ETF 印花税), 不可用时走本地副本 (正确豁免),
# 同一笔交易因依赖可用性而税费不同。现两者是同一对象, 不可能再分叉。
_STAMP_TAX_EXEMPT_CLASSES = STAMP_TAX_EXEMPT_CLASSES


def _get_commission_rate(instrument_class: str) -> float:
    try:
        from my_trader_pkg.configs.commission import get_commission_manager

        mgr = get_commission_manager()
        rate, _ = mgr.get_rate(instrument_class)
        return rate
    except Exception:
        return _FALLBACK_RATES.get(instrument_class, _DEFAULT_RATE)


def _get_stamp_tax_rate(instrument_class: str) -> float:
    try:
        from my_trader_pkg.configs.commission import get_commission_manager

        mgr = get_commission_manager()
        return mgr.estimate_stamp_tax(10000.0, "SELL", instrument_class) / 10000.0
    except Exception:
        if instrument_class in _STAMP_TAX_EXEMPT_CLASSES:
            return 0.0
        return _STAMP_TAX_RATE


def _classify_for_commission(exchange: str, security_type: str) -> str:
    if security_type == "CB":
        return f"{exchange}_CB"
    if security_type == "ETF":
        return f"{exchange}_ETF"
    if security_type == "BOND":
        return f"{exchange}_BOND"
    return f"{exchange}_STOCK"


@dataclass
class CBRules:
    """证券交易规则."""

    security_id: str = ""
    exchange: str = ""
    security_type: str = "STOCK"
    price_tick: float = 0.01
    price_precision: int = 2
    t_plus_0: bool = False
    stamp_tax_rate: float = 0.0
    commission_rate: float = 0.0
    lot_size: int = 100
    limit_up_pct: float = 0.10
    limit_down_pct: float = 0.10
    listing_day_limit_up_pct: float = 0.10
    halt_at_20_pct: bool = False
    halt_at_30_pct: bool = False
    halt_duration_seconds: int = 1800
    is_cb: bool = False
    extra: dict[str, Any] = field(default_factory=dict)


def is_listing_day(
    code: str,
    trade_date: str,
    listing_date: str | None = None,
) -> bool:
    """LOW-03 修复 (2026-07-16): 新股/新债上市前 5 日无涨跌停限制.

    判断 ``trade_date`` 是否落在 ``code`` 上市后的前 5 个交易日内.
    可转债首日 ±30%, 第 2-5 日 ±20%; 新股前 5 日无涨跌停. 回测需据此建模.

    Parameters
    ----------
    code : str
        证券代码 (保留参数, 预留未来按品种/板块区分窗口长度).
    trade_date : str
        当前交易日 YYYYMMDD.
    listing_date : str | None
        上市日期 YYYYMMDD. ``None`` 时返回 False (向后兼容, 等价于旧行为).
    """
    # LOW-03 修复 (2026-07-16): listing_date 未提供时返回 False (向后兼容).
    if listing_date is None or trade_date is None:
        return False
    from datetime import datetime

    try:
        ld = datetime.strptime(listing_date, "%Y%m%d").replace(tzinfo=CN_TZ)
        td = datetime.strptime(trade_date, "%Y%m%d").replace(tzinfo=CN_TZ)
    except ValueError:
        return False
    # 上市后 5 个交易日 (约 7 个自然日, 含周末缓冲) 内视为上市期.
    return 0 <= (td - ld).days <= 7


# LOW-03 修复 (2026-07-16): 模块级别名, 供 classify_instrument_for_backtest 调用,
# 规避其同名 bool 参数 ``is_listing_day`` 对模块函数的局部遮蔽.
_is_listing_day_fn = is_listing_day


def classify_instrument_for_backtest(
    instrument_id: str,
    *,
    is_listing_day: bool = False,
    listing_date: str | None = None,
    trade_date: str | None = None,
) -> CBRules:
    """根据 instrument_id 返回对应的交易规则.

    支持 A股（沪市/深市）、可转债（沪深）、ETF.

    P-01 收敛：佣金/印花税费率从 CommissionManager 获取，
    品种判断委托 trading_session.is_convertible_bond 权威源。

    LOW-03 修复 (2026-07-16): 新增 listing_date / trade_date 可选参数, 用于推断
    新股/新债上市前 5 日窗口 (无涨跌停 / CB 首日 ±30%). 未提供时 (None) 保持原行为
    (is_listing_day bool 默认 False, 向后兼容); 提供日期时由 is_listing_day()
    推断, 与外部 bool 取或. LOW-06 历史备注: 原 bool 参数在生产路径恒为 False
    (runner 未传上市日期上下文), 可转债首日 ±30% 不生效; LOW-03 接通 listing_date
    推断后修复.
    """
    code = str(instrument_id).split(".")[0]
    suffix = str(instrument_id).split(".")[1] if "." in str(instrument_id) else ""
    suffix_upper = suffix.upper()

    # LOW-03 修复 (2026-07-16): 提供 listing_date + trade_date 时, 推断上市首 5 日窗口
    # (新股/新债前 5 日无涨跌停 / CB 首日 ±30%). 与外部 is_listing_day bool 取或;
    # 不传日期时保持原行为 (bool 默认 False, 向后兼容).
    if not is_listing_day and listing_date is not None and trade_date is not None:
        is_listing_day = _is_listing_day_fn(code, trade_date, listing_date)

    is_sse = suffix_upper == "SH"
    # M-04 修复：北交所 (BJ) 原先 exchange="" 误判，导致 _classify_for_commission
    # 返回 "_STOCK" 既不在 _FALLBACK_RATES 也不匹配 CommissionManager 任何类；
    # 这里显式标 "BSE" 让下游分类走 BSE_STOCK 正确费率分支.
    exchange = (
        "SSE"
        if is_sse
        else "SZSE"
        if suffix_upper == "SZ"
        else "BSE"
        if suffix_upper == "BJ"
        else ""
    )

    rules = CBRules(
        security_id=code,
        exchange=exchange,
        security_type="STOCK",
    )

    try:
        from my_trader_pkg.market.trading_session import is_convertible_bond as _is_cb
    except Exception:

        def _is_cb(iid: str) -> bool:  # type: ignore[misc]  # try/except 函数回退, 与导入版签名等价
            c = str(iid).split(".")[0]
            return c[:2] in ("11", "12", "13")

    if _is_cb(instrument_id):
        rules.security_type = "CB"
        rules.is_cb = True
        rules.price_tick = 0.001
        rules.price_precision = 3
        rules.t_plus_0 = True
        rules.stamp_tax_rate = 0.0
        inst_class = _classify_for_commission(exchange, "CB")
        rules.commission_rate = _get_commission_rate(inst_class)
        rules.lot_size = 10
        rules.limit_up_pct = 0.20
        rules.limit_down_pct = 0.20
        rules.halt_at_20_pct = True
        rules.halt_at_30_pct = True

        if is_listing_day:
            rules.listing_day_limit_up_pct = 0.30

    elif code[:2] in ("15", "16", "50", "51", "52", "56", "58"):
        # L-01 修复：补全 ETF 代码前缀（51/52/56/58/15/16 等），原列表漏 52
        rules.security_type = "ETF"
        rules.price_tick = 0.001
        rules.price_precision = 3
        rules.stamp_tax_rate = 0.0
        inst_class = _classify_for_commission(exchange, "ETF")
        rules.commission_rate = _get_commission_rate(inst_class)
        rules.lot_size = 100
        rules.limit_up_pct = 0.10
        rules.limit_down_pct = 0.10

    elif code[:2] in ("01", "02"):
        rules.security_type = "BOND"
        rules.price_tick = 0.001
        rules.price_precision = 3
        rules.stamp_tax_rate = 0.0
        inst_class = _classify_for_commission(exchange, "BOND")
        rules.commission_rate = _get_commission_rate(inst_class)
        rules.lot_size = 10

    elif (code[:2] == "30" and suffix_upper == "SZ") or (code[:2] == "68" and suffix_upper == "SH"):
        # M-05 修复：原 `and` / `or` 无括号易误读优先级，此处显式括号明确
        rules.limit_up_pct = 0.20
        rules.limit_down_pct = 0.20

    elif suffix_upper == "BJ" and code[:1] in ("4", "8", "9"):
        # AUDIT-2026-07-17 B-07 修复: BSE 股票三段前缀全覆盖:
        #   8xxxxx (老北交所/转板), 920xxx (直接上市), 430xxx (新三板精选层转北交所).
        # 旧实现仅 `code.startswith("8") and suffix=="BJ"` 覆盖 8xxxxx, 漏 920/430
        # → 这些 BSE 股票涨跌停停在默认 0.10, 实际应为 0.30. 现 BJ 后缀 + 首位
        # 4/8/9 全覆盖 (BJ 后缀已排除沪深 9xxxxx B 股 / 4xxxxx 旧中小板误判).
        rules.limit_up_pct = 0.30
        rules.limit_down_pct = 0.30
        # AUDIT-2026-07-17 B-08 修复: BSE 股票最小价格变动为 0.01 元 (与 A 股主板
        # 一致), 非 0.001 (那是可转债/BOND 才有的精度). 旧实现照搬 CB/BOND 的
        # 0.001 + precision 3, 导致回测价格撮合精度错误.
        rules.price_tick = 0.01
        rules.price_precision = 2

    if rules.security_type == "STOCK" and rules.commission_rate == 0.0:
        inst_class = _classify_for_commission(exchange, "STOCK")
        rules.commission_rate = _get_commission_rate(inst_class)
        rules.stamp_tax_rate = _get_stamp_tax_rate(inst_class)

    return rules


__all__ = [
    "CBRules",
    "classify_instrument_for_backtest",
    "is_listing_day",
]
