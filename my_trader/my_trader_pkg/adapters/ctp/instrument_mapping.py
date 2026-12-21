"""CTP 合约字段 → NT FuturesContract 入参的纯函数映射(M1b).

只依赖标准库(``decimal`` / ``datetime``),**不依赖** ``nautilus_trader`` /
``openctp_ctp`` —— 使精度推断 / 资产类别推断 / 到期日解析在最小环境可单测。NT
``FuturesContract`` 的实际构造(需 NT 类型)在 :mod:`adapters.ctp.instrument_provider`。

刻意独立成模块(不并入 ``constants.py``):避开与并行进行的行情侧增量(#18,动
``CtpMdConnection`` / md_spi / live_data_client / quote_tick)的任何共享文件冲突。
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation

from my_trader_pkg.common.constants import extract_product_code  # L12 收敛: 委托权威源
from my_trader_pkg.common.tz_utils import CN_TZ

# CTP 产品类型 TThostFtdcProductClassType(只列本模块用到的)
CTP_PRODUCT_FUTURES = "1"  # THOST_FTDC_PC_Futures(只对期货建 FuturesContract)
CTP_PRODUCT_OPTIONS = "2"  # THOST_FTDC_PC_Options(期权需 OptionsContract,留后续)

# CFFEX 国债期货品种码(→ DEBT);其余 CFFEX 视作股指(→ INDEX)。
_CFFEX_TREASURY_CODES = frozenset({"T", "TF", "TS", "TL"})
_CFFEX = "CFFEX"


def price_precision_from_tick(tick: float) -> int:
    """由最小变动价位 ``PriceTick`` 推小数精度:1.0→0、0.5→1、0.01→2、0.0001→4。

    ``tick <= 0`` / 非法 → 0(调用方应已对非法 tick 拒绝建合约)。
    """
    try:
        if tick <= 0:
            return 0
        exp = Decimal(str(tick)).normalize().as_tuple().exponent
    except (InvalidOperation, ValueError):
        return 0
    if not isinstance(exp, int):  # 'n'/'N'/'F'(NaN/Inf 等),防御
        return 0
    return max(0, -exp)


def infer_asset_class_name(exchange: str, instrument_id: str) -> str:
    """由交易所 + 品种码推断 NT 资产类别名(``"INDEX"`` / ``"DEBT"`` / ``"COMMODITY"``)。

    启发式(M1b,M2 SimNow 全品种核对):CFFEX 国债期货(T/TF/TS/TL)→ DEBT,其余
    CFFEX → INDEX(股指);其它交易所(SHFE/DCE/CZCE/INE/GFEX)→ COMMODITY。
    asset_class 在 NT 中偏报告/分类用途,近似正确即可,精确分类留后续。
    """
    if exchange == _CFFEX:
        code = extract_product_code(instrument_id).upper()
        if code in _CFFEX_TREASURY_CODES:
            return "DEBT"
        return "INDEX"
    return "COMMODITY"


def expire_date_to_ns(expire_date: str) -> int:
    """``ExpireDate``(``YYYYMMDD``)→ 该日 **CN_TZ(Asia/Shanghai)** 0 点的 Unix 纳秒;空/非法 → 0。

    §11 审计 补-2:用 ``tz_utils.CN_TZ``(权威源)替 UTC,避免到期标记差 8 小时。NT
    ``expiration_ns`` 仅作到期标记;期货实际到期为交割日当地收盘,取交易所本地日 0 点足够
    (到期告警/换月在上层处理,见设计 §10)。
    """
    s = str(expire_date).strip()
    if len(s) != 8 or not s.isdigit():
        return 0
    try:
        dt = datetime(int(s[:4]), int(s[4:6]), int(s[6:8]), tzinfo=CN_TZ)
    except ValueError:
        return 0
    return int(dt.timestamp()) * 1_000_000_000


__all__ = [
    "CTP_PRODUCT_FUTURES",
    "CTP_PRODUCT_OPTIONS",
    "expire_date_to_ns",
    "extract_product_code",
    "infer_asset_class_name",
    "price_precision_from_tick",
]
