"""akshare 基本面数据适配器.

提供 A 股基本面数据（财报/估值/行业分类）的统一查询接口，
供多因子策略和基本面量化策略使用.

依赖
----
- akshare >= 1.12.0

使用
----
::

    from my_trader_pkg.adapters.fundamental import FundamentalDataProvider

    provider = FundamentalDataProvider()

    df = provider.get_financial("600000")
    df = provider.get_valuation("600000")
    df = provider.get_industry_classification()
"""

from __future__ import annotations

import logging

import pandas as pd

logger = logging.getLogger(__name__)

_AKSHARE_AVAILABLE = False
try:
    import akshare as ak

    _AKSHARE_AVAILABLE = True
except ImportError:
    ak = None


class FundamentalDataProvider:
    """A 股基本面数据提供者（基于 akshare）."""

    def __init__(self) -> None:
        if not _AKSHARE_AVAILABLE:
            logger.warning("akshare 未安装，基本面数据不可用.请运行: pip install akshare")

    @property
    def available(self) -> bool:
        return _AKSHARE_AVAILABLE

    def get_financial(
        self,
        symbol: str,
        indicator: str = "按年度",
    ) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            if indicator != "按年度":
                # akshare stock_financial_analysis_indicator 签名是 (symbol, start_year),
                # 无 indicator 参数 —— 旧实现传 indicator= 恒抛 TypeError 被吞,
                # 本方法恒返回空 DataFrame (pyright 交叉审计 2026-08-15). 保留参数
                # 兼容调用方, 非默认值时仅告警并返回全量年报数据.
                logger.warning(
                    "get_financial: indicator=%r 不支持按报告期过滤, 返回全量年报数据",
                    indicator,
                )
            return ak.stock_financial_analysis_indicator(symbol=symbol, start_year="1900")
        except Exception as e:
            logger.error("获取财报数据失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_valuation(self, symbol: str) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            # akshare 新版已移除 stock_a_indicator_lg, 估值数据权威源改为
            # stock_value_em (东方财富个股估值: 市盈率/市净率/股息率等).
            # 旧名调用恒抛 AttributeError 被吞 → 本方法恒返回空 DataFrame
            # (pyright 交叉审计 2026-08-15).
            return ak.stock_value_em(symbol=symbol)
        except Exception as e:
            logger.error("获取估值数据失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_balance_sheet(self, symbol: str) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_financial_report_sina(stock=symbol, symbol="资产负债表")
            return df
        except Exception as e:
            logger.error("获取资产负债表失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_income_statement(self, symbol: str) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_financial_report_sina(stock=symbol, symbol="利润表")
            return df
        except Exception as e:
            logger.error("获取利润表失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_cash_flow(self, symbol: str) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_financial_report_sina(stock=symbol, symbol="现金流量表")
            return df
        except Exception as e:
            logger.error("获取现金流量表失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_industry_classification(self) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_board_industry_name_em()
            return df
        except Exception as e:
            logger.error("获取行业分类失败: %s", e)
            return pd.DataFrame()

    def get_stock_info(self, symbol: str) -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_individual_info_em(symbol=symbol)
            return df
        except Exception as e:
            logger.error("获取个股信息失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def get_stock_list(self, market: str = "A股") -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.stock_zh_a_spot_em()
            return df
        except Exception as e:
            logger.error("获取股票列表失败: %s", e)
            return pd.DataFrame()

    def get_index_components(self, symbol: str = "000300") -> pd.DataFrame:
        if not _AKSHARE_AVAILABLE:
            return pd.DataFrame()
        try:
            df = ak.index_stock_cons_csindex(symbol=symbol)
            return df
        except Exception as e:
            logger.error("获取指数成分股失败 symbol=%s: %s", symbol, e)
            return pd.DataFrame()

    def batch_financial(
        self,
        symbols: list[str],
        indicator: str = "按年度",
    ) -> dict[str, pd.DataFrame]:
        results: dict[str, pd.DataFrame] = {}
        for symbol in symbols:
            df = self.get_financial(symbol, indicator)
            if not df.empty:
                results[symbol] = df
        return results

    def batch_valuation(
        self,
        symbols: list[str],
    ) -> dict[str, pd.DataFrame]:
        results: dict[str, pd.DataFrame] = {}
        for symbol in symbols:
            df = self.get_valuation(symbol)
            if not df.empty:
                results[symbol] = df
        return results


_fundamental_provider: FundamentalDataProvider | None = None


def get_fundamental_provider() -> FundamentalDataProvider:
    global _fundamental_provider
    if _fundamental_provider is None:
        _fundamental_provider = FundamentalDataProvider()
    return _fundamental_provider


__all__ = [
    "FundamentalDataProvider",
    "get_fundamental_provider",
]
