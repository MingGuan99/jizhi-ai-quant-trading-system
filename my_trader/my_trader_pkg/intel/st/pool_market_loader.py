"""st 扫描的行情输入 pack 适配（自 st.pools 拆出，2026-11-07 大文件棘轮）。

只把显式 ``json_rows_v1`` pack 接到既有 ST 行情装载器，不另写涨跌停或连板规则。
宿主 ``st.pools`` 保留同名再导出，调用面与 patch 目标不变
（同 ``st.pool_artifacts``、``st.market_loader`` 先例）。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

import pandas as pd

from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.intel.board_series_common import _frame_day
from my_trader_pkg.intel.market_data.errors import MarketInputError
from my_trader_pkg.intel.st.market_loader import load_market

logger = logging.getLogger(__name__)


class _PackDailySource:
    """已验证引用的只读日线视图；只映射字段，不访问终端或本地行情缓存。"""

    def __init__(self, resolution: Any, codes: list[str]) -> None:
        self.stock_symbols: set[str] = set()
        for code in codes:
            try:
                symbol = route_plain_to_xt_symbol(code)
                if symbol:
                    self.stock_symbols.add(symbol)
            except Exception as exc:
                logger.debug("ST pack 代码后缀路由失败，跳过 %s: %s", code, exc)
        self.details = {
            str(row.get("symbol") or row.get("code") or "").split(".")[0]: row
            for row in resolution.read_json_rows("instrument_detail")
        }
        self.frames = self._dataset_frames(resolution, "stock_daily")
        self.index_frames: dict[str, pd.DataFrame] = {}
        if "index_daily" in resolution.evidence.get("inputs", {}):
            try:
                self.index_frames = self._dataset_frames(resolution, "index_daily")
            except (MarketInputError, OSError, ValueError) as exc:
                # registry 将 index_daily 定为可选；与 load_market 的指数异常分支同口径。
                logger.warning("ST 可选指数输入不可用，保留股票日线，指数收益未知: %s", exc)

    @staticmethod
    def _dataset_frames(resolution: Any, dataset: str) -> dict[str, pd.DataFrame]:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in resolution.read_json_rows(dataset):
            symbol = str(row.get("symbol") or row.get("code") or "")
            if not symbol:
                raise MarketInputError(f"ST {dataset} 行缺少 symbol/code")
            day = _frame_day(
                row.get("biz_date") or row.get("date") or row.get("trade_date") or row.get("day")
            )
            if day is None:
                raise MarketInputError(f"ST {dataset} 行日期非法: {symbol}")
            mapped = dict(row)
            mapped["date"] = day.strftime("%Y%m%d")
            # 与 build_board_series 一致：字段缺席代表正常；显式非法值仍拒绝。
            mapped.setdefault("suspendFlag", 0)
            if "pre_close" in row:
                mapped["preClose"] = row["pre_close"]
            grouped.setdefault(symbol, []).append(mapped)
        return {
            symbol: pd.DataFrame(rows).set_index("date").sort_index()
            for symbol, rows in grouped.items()
        }

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        return dict(self.details.get(symbol.split(".")[0], {}))

    def get_market_data_ex(
        self,
        fields: list[str],
        symbols: list[str],
        *,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, pd.DataFrame]:
        if period != "1d" or fill_data or dividend_type != "none":
            raise MarketInputError("ST pack 只提供未复权、无填充的真实日线")
        result: dict[str, pd.DataFrame] = {}
        for symbol in symbols:
            # 可选指数不能为缺失的必需股票日线补位，两个数据集不拼行。
            frames = self.frames if symbol in self.stock_symbols else self.index_frames
            frame = frames.get(symbol)
            if frame is None:
                frame = frames.get(symbol.split(".")[0])
            if frame is None:
                continue
            selected = frame
            if start_time:
                selected = selected.loc[selected.index >= start_time]
            if end_time:
                selected = selected.loc[selected.index <= end_time]
            if count >= 0:
                selected = selected.tail(count)
            # 缺字段保持缺席，交既有装载器拒绝；不填零或合成停牌 bar。
            result[symbol] = selected.loc[
                :, [field for field in fields if field in selected]
            ].copy()
        return result


def _pack_market_loader(resolution: Any, codes: list[str], biz_date: _dt.date) -> dict[str, Any]:
    """保留历史与合约身份，复用 ST 权威输出完整行情业务形状。"""
    market = load_market(None, codes, biz_date, xtdata=_PackDailySource(resolution, codes))
    market["provider_id"] = "market_input_pack"
    return market


__all__ = ["_pack_market_loader"]
