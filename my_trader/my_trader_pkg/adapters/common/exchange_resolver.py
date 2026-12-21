"""C-05 权威源：交易所标识统一解析器（2026-05-07）.

旧版本中存在 4 个语义重叠的 exchange 推断函数：

- ``execution_sender.infer_exchange_char_for_order(client, order_ref) -> str``
- ``execution_sender.infer_exchange_char_for_venue(client, venue_order_id) -> str``
- ``execution_shared._instrument_id_to_market_id(instrument_id) -> str``
- ``adapters/common/constants.py:infer_exchange_suffix(instrument_id_str, exchange) -> str``

调用方需要根据手头数据（order_ref / venue_order_id / instrument_id）选不同函数，
返回值在 ``market_id`` / ``exchange_char`` / ``exchange_suffix`` / ``exchange_full``
四种语义间分裂.

本模块提供统一接口 ``ExchangeResolver``：

- 接受任一种入参；
- 返回 ``ExchangeIdentity`` 数据类，含全部四种标识，调用方按需取用；
- 内部委托现有权威实现，保证 backward compatibility（不破坏现有行为）.

依赖关系：
    constants.py 提供常量映射 → exchange_resolver.py 是上层组合
    旧 4 个函数将在下一阶段改为薄 wrapper 委托到本模块.

复用 nautilus_trader 原生能力的考量：
    NT 的 ``InstrumentId`` 有 ``venue`` 字段，理论上能反推出交易所；
    但本系统的 venue 字段含 ``HUAXIN`` / ``XSHG`` / ``SSE`` 三种异构值，
    且涉及华鑫柜台 ``MarketID``（'1'/'2'/'3'）这种 venue 不持有的非 NT 概念，
    因此需要自研 resolver；NT InstrumentId 仅作为输入解析端点.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, ClassVar

from my_trader_pkg.adapters.common.constants import (
    DEFAULT_EXCHANGE_SUFFIX,
    EXCHANGE_FULL_TO_SUFFIX,
    EXCHANGE_SUFFIX_TO_FULL,
    EXCHANGE_TO_MARKET_ID,
    MARKET_ID_TO_EXCHANGE,
    MARKET_ID_TO_SUFFIX,
    _resolve_suffix_internal,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExchangeIdentity:
    """统一交易所身份标识 —— 一处解析，调用方任意取用.

    属性
    ----
    market_id : str
        华鑫柜台 ``MarketID`` 字符（'1'=SSE / '2'=SZSE / '3'=HKEX / '4'=BJE）；
        柜台 cancel_order / submit_order 的 ``exchange_id`` 入参用此值.
    exchange_char : str
        别名，与 ``market_id`` 等价；保留兼容旧调用方命名.
    suffix : str
        NT InstrumentId 后缀（"SH"/"SZ"/"BJ"）；用于拼接 ``600519.SH``.
    full : str
        交易所全名（"SSE"/"SZSE"/"BJSE"）；用于柜台 exchange 字段长名.
    """

    market_id: str
    suffix: str
    full: str

    @property
    def exchange_char(self) -> str:
        """市场代码别名（与 market_id 等价）."""
        return self.market_id

    def __post_init__(self) -> None:
        # 任何字段为空都视为非法身份，调用方应据此 fail-closed
        if not self.market_id or not self.suffix or not self.full:
            logger.warning(
                "[C-05] ExchangeIdentity 字段不完整: market_id=%r suffix=%r full=%r",
                self.market_id,
                self.suffix,
                self.full,
            )


class ExchangeResolver:
    """统一解析器：从任一入参（instrument_id / order_ref / venue_order_id）
    解析为 ``ExchangeIdentity``."""

    # A-07 收敛 (2026-05-09) / Arch-01 P1-02 (2026-05-10): 无法解析标的时的兜底
    # 后缀，复用 constants 权威默认（上交所 'SH'）。execution / nav_actor / sim
    # 在 ``try_from_instrument_id`` 返回 None 时据此降级。
    DEFAULT_SUFFIX: ClassVar[str] = DEFAULT_EXCHANGE_SUFFIX

    @staticmethod
    def from_suffix(suffix: str) -> ExchangeIdentity:
        """从短后缀（"SH"/"SZ"/"BJ"）构造完整身份."""
        s = (suffix or "").upper()
        full = EXCHANGE_SUFFIX_TO_FULL.get(s)
        if full is None:
            raise ValueError(f"[C-05] 未知交易所 suffix={suffix!r}")
        market_id = EXCHANGE_TO_MARKET_ID.get(full)
        if market_id is None:
            raise ValueError(f"[C-05] 交易所 {full!r}(suffix={s!r}) 无对应 market_id")
        return ExchangeIdentity(market_id=market_id, suffix=s, full=full)

    @staticmethod
    def from_market_id(market_id: str) -> ExchangeIdentity:
        """从柜台 MarketID 字符（'1'/'2'/'3'）构造完整身份."""
        m = str(market_id).strip()
        full = MARKET_ID_TO_EXCHANGE.get(m)
        if full is None:
            raise ValueError(f"[C-05] 未知 market_id={market_id!r}")
        suffix = MARKET_ID_TO_SUFFIX.get(m) or EXCHANGE_FULL_TO_SUFFIX.get(full, "")
        return ExchangeIdentity(market_id=m, suffix=suffix, full=full)

    @staticmethod
    def from_full(full: str) -> ExchangeIdentity:
        """从交易所长名（"SSE"/"SZSE"/"BJSE"）构造完整身份."""
        f = (full or "").upper()
        suffix = EXCHANGE_FULL_TO_SUFFIX.get(f, "")
        market_id = EXCHANGE_TO_MARKET_ID.get(f)
        if market_id is None:
            raise ValueError(f"[C-05] 未知交易所 full={full!r}")
        return ExchangeIdentity(market_id=market_id, suffix=suffix, full=f)

    @classmethod
    def from_instrument_id(cls, instrument_id: Any) -> ExchangeIdentity:
        """从 InstrumentId / 字符串 / 任何能转 str 的对象解析.

        实现委托 ``constants._resolve_suffix_internal``（D-15 核心实现），
        保证与既有 ``execution_shared._instrument_id_to_market_id`` 行为一致，
        且不触发 deprecated wrapper ``infer_exchange_suffix`` 的
        DeprecationWarning（AC-20260725-01 权威源倒挂修复）。
        """
        iid_str = str(instrument_id)
        suffix = _resolve_suffix_internal(iid_str)
        return cls.from_suffix(suffix)

    @classmethod
    def try_from_instrument_id(cls, instrument_id: Any) -> ExchangeIdentity | None:
        """``from_instrument_id`` 的安全变体：无法解析时返回 ``None`` 而非抛异常.

        A-07 收敛 (2026-05-09) / Arch-01 P1-02 (2026-05-10) 设计的 "try" 语义入口，
        供 ``nav_actor`` / ``execution`` / ``sim`` 的 market_id 与费用推导在不可解析
        标的上优雅降级（调用方据 ``None`` 走 ``DEFAULT_SUFFIX`` 兜底，不再裸抛
        ``AttributeError``）.
        """
        try:
            return cls.from_instrument_id(instrument_id)
        except Exception:
            return None

    @classmethod
    def from_order_ref(cls, client: Any, order_ref: int) -> ExchangeIdentity:
        """从 order_ref 反查 client metadata 中的 instrument_id 并解析.

        替代 ``execution_sender.infer_exchange_char_for_order``.
        """
        with client._data_lock:
            cli_id = client._order_ref_to_client.get(order_ref)
            meta = client._order_metadata.get(str(cli_id) if cli_id else "", {})
        instrument_id = meta.get("instrument_id")
        if instrument_id is None:
            raise ValueError(f"[C-05] 无法从 order_ref={order_ref} 推断交易所，metadata 缺失")
        return cls.from_instrument_id(instrument_id)

    @classmethod
    def from_venue_order_id(cls, client: Any, venue_order_id: Any) -> ExchangeIdentity:
        """从 venue_order_id 反查 client mapping 中的 instrument_id 并解析.

        替代 ``execution_sender.infer_exchange_char_for_venue``.
        """
        with client._data_lock:
            cli_id = client._venue_order_to_client_order.get(venue_order_id)
            meta = client._order_metadata.get(str(cli_id) if cli_id is not None else "", {})
        instrument_id = meta.get("instrument_id")
        if instrument_id is None:
            raise ValueError(
                f"[C-05] 无法从 venue_order_id={venue_order_id} 推断交易所，metadata 缺失"
            )
        return cls.from_instrument_id(instrument_id)


__all__ = [
    "ExchangeIdentity",
    "ExchangeResolver",
]
