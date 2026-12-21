"""MiniQMT xtdata 只读端口（供 BigQMT 执行域风控/公司行为使用）。

该端口只封装官方 ``xtdata`` 的行情、合约详情和除权因子读取；订单、账户、
持仓和成交永远不在此模块实现。双域执行客户端通过它读取风险价和公司行为，
从而不会把 BigQMT RPC 的 ``DataPort`` 误当成行情事实源。
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from time import time_ns
from typing import Any, Mapping

from .bigqmt_rpc.dto import DividendFactorsDTO, InstrumentDetailDTO, QuoteDTO, SnapshotDTO


def _number(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return result if result == result and result not in (float("inf"), float("-inf")) else default


def _first_level(raw: Mapping[str, Any], name: str) -> float:
    value = raw.get(name)
    if isinstance(value, (list, tuple)):
        return _number(value[0]) if value else 0.0
    return _number(raw.get(f"{name}[0]"))


def _rows(value: Any) -> tuple[Mapping[str, Any], ...]:
    """将 pandas/DataFrame、dict-of-lists 和行列表统一为记录序列。"""
    if value is None:
        return ()
    if hasattr(value, "to_dict"):
        try:
            value = value.to_dict("records")
        except TypeError:
            value = value.to_dict()
    if isinstance(value, Mapping):
        if all(isinstance(v, (list, tuple)) for v in value.values()):
            keys = tuple(value)
            length = max((len(value[k]) for k in keys), default=0)
            return tuple({k: value[k][i] for k in keys if i < len(value[k])} for i in range(length))
        return (dict(value),)
    if isinstance(value, (list, tuple)):
        return tuple(dict(row) for row in value if isinstance(row, Mapping))
    return ()


@dataclass(frozen=True)
class _MiniQmtConnection:
    connected: bool = True


class MiniQmtXtDataPort:
    """官方 xtdata 的只读适配器，接口形状与 BigQMT DataPort 对齐。"""

    domain = "data"
    source_profile = "miniquote_xtdata"

    def __init__(self, *, data_dir: str = "") -> None:
        self.data_dir = str(data_dir or "")
        self._connected = False

    @property
    def connected(self) -> bool:
        return self._connected

    def _module(self) -> Any:
        from xtquant import xtdata

        return xtdata

    def connect(self, **_kwargs: Any) -> _MiniQmtConnection:
        from . import ensure_xtdata_ini

        ensure_xtdata_ini()
        xtdata = self._module()
        connect = getattr(xtdata, "connect", None)
        if callable(connect):
            connect()
        self._connected = True
        return _MiniQmtConnection()

    def disconnect(self) -> None:
        xtdata = self._module()
        disconnect = getattr(xtdata, "disconnect", None)
        if callable(disconnect):
            disconnect()
        self._connected = False

    def snapshot_quote(self, symbol: str) -> SnapshotDTO:
        code = str(symbol)
        raw_result = self._module().get_full_tick([code])
        raw = raw_result.get(code) if isinstance(raw_result, Mapping) else None
        if not isinstance(raw, Mapping):
            return SnapshotDTO(symbol=code, quote=None, asof_ts_ns=time_ns(), complete=False)
        last = _number(raw.get("lastPrice"))
        if last <= 0:
            return SnapshotDTO(symbol=code, quote=None, asof_ts_ns=time_ns(), complete=False)
        from .xtdata_converter import _parse_xt_tick_time_ns

        source_ts = _parse_xt_tick_time_ns(raw) or time_ns()
        quote = QuoteDTO(
            symbol=code,
            last_price=Decimal(str(last)),
            source_ts_ns=source_ts,
            recv_ts_ns=time_ns(),
            bid_price=Decimal(str(_first_level(raw, "bidPrice")))
            if _first_level(raw, "bidPrice") > 0
            else None,
            ask_price=Decimal(str(_first_level(raw, "askPrice")))
            if _first_level(raw, "askPrice") > 0
            else None,
            bid_size=Decimal(str(_first_level(raw, "bidVol")))
            if _first_level(raw, "bidVol") > 0
            else None,
            ask_size=Decimal(str(_first_level(raw, "askVol")))
            if _first_level(raw, "askVol") > 0
            else None,
        )
        return SnapshotDTO(symbol=code, quote=quote, asof_ts_ns=source_ts, complete=True)

    # Historical name used by a few callers; both are read-only quote operations.
    get_full_tick = snapshot_quote

    def get_instrument_detail(self, symbol: str) -> InstrumentDetailDTO:
        code = str(symbol)
        raw = self._module().get_instrument_detail(code)
        if not isinstance(raw, Mapping):
            raw = {}
        return InstrumentDetailDTO(
            symbol=code,
            price_tick=Decimal(str(_number(raw.get("PriceTick", raw.get("priceTick"))))),
            upper_limit=Decimal(str(_number(raw.get("UpStopPrice", raw.get("upStopPrice")))))
            or None,
            lower_limit=Decimal(str(_number(raw.get("DownStopPrice", raw.get("downStopPrice")))))
            or None,
            raw=dict(raw),
        )

    def get_dividend_factors(
        self, symbol: str, start_time: str = "", end_time: str = ""
    ) -> DividendFactorsDTO:
        code = str(symbol)
        factors = self._module().get_divid_factors(code, start_time, end_time)
        return DividendFactorsDTO(symbol=code, raw=_rows(factors))


__all__ = ["MiniQmtXtDataPort"]
