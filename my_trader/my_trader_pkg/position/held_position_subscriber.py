"""启动后自动订阅账户已有持仓行情的 NT Actor。

问题
----
引擎此前只订阅**策略标的**(命令行 / ``MT_HFT_STRATEGIES`` 指定的标的)。账户里的
**非策略持仓**(隔夜底仓、其它策略遗留仓、Web 手动建仓、带外成交等)没有任何行情
订阅 → ``DailyLossGuard`` / ``NAVActor`` 计算这些持仓的未实现盈亏时按 0 计 → **深度
浮亏对风控不可见**(日内亏损硬止损 fail-open)。实盘日志实测:
``DailyLossGuard: 1 个持仓行情缺失 ['603019.XTQUANT']``。

方案
----
本 Actor 在 ``on_start``(NT 启动对账已把柜台持仓填进 ``cache.positions``)枚举所有
未平仓持仓,逐个 ``subscribe_quote_ticks``;并订阅 ``events.position.*``,捕获对账
迟到 / 运行期带外新开的持仓。订阅幂等(``_subscribed`` 去重 + 数据客户端 refcount)。

venue:方案A(2026-06-25)后持仓 instrument 与 xtdata 行情同为**交易所 venue**(.SZ),
``subscribe_quote_ticks(pos.instrument_id)`` 直接同 venue 匹配,风控经 ``MarketDataView``
即可读到其行情(无需跨 venue 归一)。

开关
----
``MT_AUTO_SUBSCRIBE_POSITIONS``(默认开启;设 ``0`` / ``false`` / ``no`` 关闭)。
关闭即回到"只订策略标的"的旧行为。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


# 延迟导入,避免 nautilus_trader 未安装时模块导入即失败(与 nav_actor 同款)。
_NT_ACTOR_BASE: type = object
_NAUTILUS_OK = False
try:
    from nautilus_trader.common import DataActor as _NTActorBase

    _NT_ACTOR_BASE = _NTActorBase
    _NAUTILUS_OK = True
except ImportError:
    logger.debug("nautilus_trader 不可导入，Actor 基类回落 object，模块仍可用", exc_info=True)
    pass


class HeldPositionSubscriber(_NT_ACTOR_BASE):
    """启动 + 运行期自动订阅账户持仓行情,消除非策略持仓的风控浮亏盲区。"""

    def __init__(self) -> None:
        if _NAUTILUS_OK:
            super().__init__()
        # 已订阅 instrument 去重(避免对同一持仓重复 subscribe / 刷日志)。
        self._subscribed: set[Any] = set()

    def set_business_events(self, delivery: Any) -> None:
        self._business_events = delivery

    def on_start(self) -> None:
        self._subscribe_open_positions("on_start")
        self._business_events.subscribe_positions("held-position-quotes", self._on_position_event)

    def on_stop(self) -> None:
        self._business_events.unsubscribe_positions("held-position-quotes")

    # ── 内部 ──────────────────────────────────────────────────────────────

    def _on_position_event(self, event: Any) -> None:
        iid: Any = None
        if isinstance(event, dict):
            from nautilus_trader.model import InstrumentId

            iid = InstrumentId.from_str(event["instrument_id"])
        else:
            iid = getattr(event, "instrument_id", None)
        if iid is not None:
            # 平仓事件也会进来,但订阅幂等且保留订阅无害(不主动退订,避免误退策略
            # 仍需的行情)。
            self._subscribe_one(iid, "position_event")

    def _subscribe_open_positions(self, reason: str) -> None:
        cache = getattr(self, "cache", None)
        if cache is None:
            return
        try:
            positions = cache.positions_open()
        except Exception as e:
            self._log_warn(f"HeldPositionSubscriber 读取持仓失败: {e}")
            return
        for pos in positions:
            iid = getattr(pos, "instrument_id", None)
            if iid is not None:
                self._subscribe_one(iid, reason)

    def _subscribe_one(self, iid: Any, reason: str) -> None:
        if iid in self._subscribed:
            return
        cache = getattr(self, "cache", None)
        # instrument 不在 cache 无法订阅(对账建仓必已注册 instrument,理论恒在;
        # 防御性跳过 + 告警,绝不抛)。
        if cache is not None and cache.instrument(iid) is None:
            self._log_warn(f"持仓 {iid} 无 cache instrument,跳过自动订阅行情")
            return
        try:
            self.subscribe_quotes(iid)
            self._subscribed.add(iid)
            self._log_info(f"自动订阅持仓行情({reason}): {iid}")
        except Exception as e:
            self._log_warn(f"自动订阅持仓行情失败 {iid}: {e}")

    def _log_info(self, msg: str) -> None:
        if hasattr(self, "log"):
            self.log.info(msg)
        else:
            logger.info(msg)

    def _log_warn(self, msg: str) -> None:
        if hasattr(self, "log"):
            self.log.warning(msg)
        else:
            logger.warning(msg)
