from __future__ import annotations

import copy
import logging
import math
import os
import re
import threading
import time
from collections import deque
from dataclasses import dataclass, field, replace
from enum import Enum
from itertools import islice
from typing import Any, Literal, Self

from pydantic import BaseModel, Field, model_validator
from readerwriterlock import rwlock

from my_trader_pkg.ipc.wire_schema import QUOTE_WIRE_FIELDS

logger = logging.getLogger(__name__)


def _safe_float(v: float, default: float = 0.0) -> float:
    """NaN/Inf 守卫：非法浮点值替换为默认值，防止 JSON 序列化失败。

    ⚠️ 对于价格类字段，调用方应优先使用 ``_safe_price`` 以 0.0 价格
    不会被静默注入交易链路——0.0 价格在金融场景下是危险的。
    """
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return default
    fv = float(v)
    if math.isnan(fv) or math.isinf(fv):
        logger.warning(f"NaN/Inf detected in float field, replacing with {default}: value={v!r}")
        return default
    return fv


def _safe_price(v: float) -> float | None:
    """价格字段专用守卫：NaN/Inf 返回 None 而非 0.0。

    金融数据中 0.0 价格是危险的（可能被下游误用为真实价格），
    因此价格类字段遇到非法值应返回 None，由调用方决定如何处理。
    """
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    fv = float(v)
    if math.isnan(fv) or math.isinf(fv):
        logger.warning(f"NaN/Inf detected in price field, returning None: value={v!r}")
        return None
    return fv


class OrderEventType(str, Enum):
    SUBMITTED = "SUBMITTED"
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    CANCELED = "CANCELED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    EXPIRED = "EXPIRED"

    @classmethod
    def _missing_(cls, value: Any) -> Self | None:
        try:
            from my_trader_pkg.ipc.wire_schema import ORDER_STATUS_ALIASES
        except ImportError:
            return None
        if isinstance(value, str):
            canonical = ORDER_STATUS_ALIASES.get(value.upper(), value.upper())
            for member in cls:
                if member.value == canonical:
                    return member
        return None


@dataclass
class QuoteSnapshot:
    """行情快照，字段名与 wire schema 对齐以消除 to_dict() 中的手动映射。

    一次性属性访问开销低于手写 dict 的逐字段拷贝，且新增字段时只需在 dataclass
    加一行，无需同时改 to_dict() 方法体。
    """

    instrument_id: str
    exchange: str
    bid_price: float = 0.0
    ask_price: float = 0.0
    bid_size: float = 0.0
    ask_size: float = 0.0
    last_price: float = 0.0
    volume: float = 0.0
    turnover: float = 0.0
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    pre_close: float = 0.0
    upper_limit: float = 0.0
    lower_limit: float = 0.0
    num_trades: int = 0
    timestamp_ns: int = 0
    bid_prices: list[float] = field(default_factory=list)
    bid_sizes: list[float] = field(default_factory=list)
    ask_prices: list[float] = field(default_factory=list)
    ask_sizes: list[float] = field(default_factory=list)
    lot_size: int = 0
    # 前端辅助字段（2026-07）：标的名称 + 最小价格变动单位
    name: str | None = None
    tick_size: float | None = None

    _PRICE_FIELDS: frozenset[str] = field(
        default=frozenset(
            {
                "bid_price",
                "ask_price",
                "last_price",
                "open",
                "high",
                "low",
                "pre_close",
                "upper_limit",
                "lower_limit",
            }
        ),
        init=False,
        repr=False,
        compare=False,
    )
    # X-009 (2026-08-16): 字段列表不再手写第 4 份拷贝, 从 wire_schema 单一真源
    # 派生(sorted 保证 to_dict 键序确定性); 四个 dataclass(QuoteSnapshot/
    # PositionSnapshot/OrderEventRecord/StrategyStatus) 的字段集与 wire frozenset
    # 的机械比对见 tests/audit_regression/test_audit_x_group_contract_tz_20260816.py
    # ::TestX009SchemasDataclassAlignment, 单侧加字段即测试红.
    _WIRE_FIELDS: list[str] = field(
        default_factory=lambda: sorted(QUOTE_WIRE_FIELDS),
        init=False,
        repr=False,
        compare=False,
    )

    def to_dict(self) -> dict[str, Any]:
        def _price_or_none(v: float) -> float | None:
            if v < 0:
                return None
            return _safe_price(v)

        result: dict[str, Any] = {}
        for key in self._WIRE_FIELDS:
            val = getattr(self, key)
            if key in self._PRICE_FIELDS:
                result[key] = _price_or_none(val)
            elif key in ("bid_prices", "ask_prices"):
                result[key] = [_safe_price(p) for p in val[:10]]
            elif key in ("bid_sizes", "ask_sizes"):
                result[key] = [_safe_float(s) for s in val[:10]]
            else:
                result[key] = _safe_float(val) if isinstance(val, float) else val
        return result


@dataclass
class PositionSnapshot:
    instrument_id: str
    side: str
    quantity: float
    avg_entry_price: float
    unrealized_pnl: float
    realized_pnl: float
    margin_used: float
    timestamp_ns: int
    account_id: str = "default"
    # CTP 期货今/昨仓拆分;A 股 / 其它 venue 为 None → 前端显示 —(见 position_today_yd.py)
    today_qty: int | None = None
    yesterday_qty: int | None = None

    def to_dict(self) -> dict[str, Any]:
        def _price_or_none(v: float) -> float | None:
            if v < 0:
                return None
            return _safe_price(v)

        return {
            "instrument_id": self.instrument_id,
            "side": self.side,
            "quantity": _safe_float(self.quantity),
            "avg_entry_price": _price_or_none(self.avg_entry_price),
            "unrealized_pnl": _safe_float(self.unrealized_pnl),
            "realized_pnl": _safe_float(self.realized_pnl),
            "margin_used": _safe_float(self.margin_used),
            "today_qty": self.today_qty,
            "yesterday_qty": self.yesterday_qty,
            "timestamp_ns": self.timestamp_ns,
            "account_id": self.account_id,
        }


@dataclass
class OrderEventRecord:
    order_id: str
    instrument_id: str
    side: str
    order_type: str
    quantity: float
    price: float = 0.0
    filled_quantity: float = 0.0
    avg_fill_price: float = 0.0
    status: OrderEventType = OrderEventType.SUBMITTED
    strategy_id: str = ""
    timestamp_ns: int = 0
    rejection_reason: str = ""
    commission: float = 0.0
    slippage: float = 0.0
    decision_price: float | None = None
    arrival_price: float | None = None
    account_id: str = "default"

    def to_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "instrument_id": self.instrument_id,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": _safe_float(self.quantity),
            "price": _safe_price(self.price),
            "filled_quantity": _safe_float(self.filled_quantity),
            "avg_fill_price": _safe_price(self.avg_fill_price),
            "status": self.status.value,
            "strategy_id": self.strategy_id,
            "timestamp_ns": self.timestamp_ns,
            "rejection_reason": self.rejection_reason,
            "commission": _safe_float(self.commission),
            "slippage": _safe_float(self.slippage),
            "decision_price": _safe_price(self.decision_price)
            if self.decision_price is not None
            else None,
            "arrival_price": _safe_price(self.arrival_price)
            if self.arrival_price is not None
            else None,
            "account_id": self.account_id,
        }


@dataclass
class StrategyStatus:
    strategy_id: str
    strategy_name: str
    status: str
    parameters: dict[str, Any]
    position_count: int
    order_count: int
    total_pnl: float
    win_rate: float
    sharpe_ratio: float
    max_drawdown: float
    trades_today: int
    last_update_ns: int

    def to_dict(self) -> dict:
        return {
            "strategy_id": self.strategy_id,
            "strategy_name": self.strategy_name,
            "status": self.status,
            "parameters": _sanitize_parameters(self.parameters),
            "position_count": self.position_count,
            "order_count": self.order_count,
            "total_pnl": _safe_float(self.total_pnl),
            "win_rate": _safe_float(self.win_rate),
            "sharpe_ratio": _safe_float(self.sharpe_ratio),
            "max_drawdown": _safe_float(self.max_drawdown),
            "trades_today": self.trades_today,
            "last_update_ns": self.last_update_ns,
        }


_SENSITIVE_PARAM_KEYS = frozenset(
    {
        "password",
        "secret",
        "token",
        "api_key",
        "apikey",
        "private_key",
        "auth",
        "credential",
        "access_key",
        "secret_key",
    }
)


# F-042: 旧实现用 `kw in k.lower()` 子串匹配,把 authorized_capital(含 "auth")
# 之类的正常字段误脱敏。改为词边界匹配:关键词必须作为独立 token 出现
# (前后邻接字符串起止/下划线/点/短横线/空格),真实敏感键(password/api_key/
# strategy_token 等)仍照常命中。
# AU-002 (2026-08-16 审计): 后边界放宽数字 —— password1/token2 这类数字后缀
# 变体仍是敏感键;词边界只挡字母拼接(authorized 不再误杀 auth)。
# FU-002 (2026-08-16 随访审计): 后边界补 s —— passwords/tokens/secrets 等复数形式
# 仍是敏感键(F-042 词边界改造的残余漏杀);仅剩纯字母拼接(如 authorized)被挡下。
# 24H-002 (2026-08-17): 双层匹配 —— 强敏感词(密码/密钥/凭证类)按子串匹配,
# userPassword/accessToken/mypassword 这类无分隔符拼接(camelCase/小写粘连)
# 仍是敏感键, 不得因词边界漏杀; 弱词(auth)仍走词边界防 authorized 误杀。
_SENSITIVE_KEY_TOKEN_RE = re.compile(
    r"(?:^|[_\-. ]|\d)("
    + "|".join(re.escape(kw) for kw in sorted(_SENSITIVE_PARAM_KEYS, key=len, reverse=True))
    + r")(?:$|[_\-. ]|[0-9]|s)",
    re.IGNORECASE,
)

# 24H-002: 强敏感词子串匹配层 —— 这些词几乎不可能以字母拼接形式出现在
# 良性参数名里;误杀方向是"多脱敏"(安全方向), 漏杀方向是"泄密"(危险方向),
# 取子串匹配保证覆盖面。弱词("auth")不在此列, 继续由词边界层防误杀。
_STRONG_SENSITIVE_SUBSTRINGS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "credential",
    "access_key",
    "secret_key",
)
_STRONG_SENSITIVE_SUBSTR_RE = re.compile(
    "|".join(re.escape(kw) for kw in sorted(_STRONG_SENSITIVE_SUBSTRINGS, key=len, reverse=True)),
    re.IGNORECASE,
)


def _sanitize_parameters(params: dict[str, Any]) -> dict[str, Any]:
    """脱敏策略参数中可能包含敏感信息的键值。

    匹配规则（双层，键名不区分大小写）：
    1. 强敏感词（password / secret / token / api_key 等）子串命中即脱敏
       —— 覆盖 userPassword / accessToken / password1 等拼接变体；
    2. 弱词（auth）按词边界命中才脱敏 —— 避免 authorized_capital 误杀。
    命中后值替换为 ``***REDACTED***``。
    """
    sanitized: dict[str, Any] = {}
    for k, v in params.items():
        if _STRONG_SENSITIVE_SUBSTR_RE.search(k) or _SENSITIVE_KEY_TOKEN_RE.search(k):
            sanitized[k] = "***REDACTED***"
        elif isinstance(v, dict):
            sanitized[k] = _sanitize_parameters(v)
        else:
            sanitized[k] = v
    return sanitized


class DataStore:
    # F-040: 行情表上限（与订单 deque 同量级），update_quote 按插入序 FIFO 淘汰
    _MAX_QUOTES: int = 5000

    _instance: DataStore | None = None
    _class_lock = threading.Lock()

    def __new__(cls) -> DataStore:
        with cls._class_lock:
            if cls._instance is None:
                instance = super().__new__(cls)
                try:
                    instance._init()
                except Exception:
                    cls._instance = None
                    raise
                cls._instance = instance
        return cls._instance

    @classmethod
    def _reset_instance(cls) -> None:
        with cls._class_lock:
            old = cls._instance
            cls._instance = None
            if old is not None and hasattr(old, "_initialized"):
                old._initialized = False

    def _init(self) -> None:
        if getattr(self, "_initialized", False):
            return
        self._initialized = True
        self._quotes: dict[str, QuoteSnapshot] = {}
        self._positions: dict[str, PositionSnapshot] = {}
        self._orders: deque[OrderEventRecord] = deque(maxlen=5000)
        self._strategies: dict[str, StrategyStatus] = {}
        self._equity_curve: deque[dict[str, Any]] = deque(maxlen=1440)
        self._audit_log: deque[dict[str, Any]] = deque(maxlen=1000)
        self._data_lock: rwlock.RWLockFair = rwlock.RWLockFair()
        self._pending_orders: set[str] = set()
        self._order_dedup_keys: set[tuple[str, str, int]] = set()
        self._order_dedup_queue: deque[tuple[str, str, int]] = deque(maxlen=10000)
        self._last_engine_metrics: dict[str, Any] = {}

    def update_quote(self, quote: QuoteSnapshot) -> None:
        with self._data_lock.gen_wlock():
            # F-040: 上限 FIFO 淘汰 —— 只增不删会在 watch-list/universe 长期
            # 变化时慢速膨胀;达到上限时按插入序淘汰最旧标的(与订单 deque 同量级)。
            if quote.instrument_id not in self._quotes and len(self._quotes) >= self._MAX_QUOTES:
                oldest = next(iter(self._quotes))
                self._quotes.pop(oldest, None)
            self._quotes[quote.instrument_id] = quote

    def clear_strategies(self) -> None:
        with self._data_lock.gen_wlock():
            self._strategies.clear()

    def clear_positions(self) -> None:
        with self._data_lock.gen_wlock():
            self._positions.clear()

    def clear_orders(self) -> None:
        with self._data_lock.gen_wlock():
            self._orders.clear()
            self._pending_orders.clear()
            self._order_dedup_keys.clear()
            self._order_dedup_queue.clear()

    def clear_all(self) -> None:
        with self._data_lock.gen_wlock():
            self._quotes.clear()
            self._strategies.clear()
            self._positions.clear()
            self._orders.clear()
            self._pending_orders.clear()
            self._order_dedup_keys.clear()
            self._order_dedup_queue.clear()

    def get_quote(self, instrument_id: str) -> QuoteSnapshot | None:
        with self._data_lock.gen_rlock():
            q = self._quotes.get(instrument_id)
            if q is None:
                return None
            return replace(
                q,
                bid_prices=list(q.bid_prices),
                bid_sizes=list(q.bid_sizes),
                ask_prices=list(q.ask_prices),
                ask_sizes=list(q.ask_sizes),
            )

    def get_all_quotes(self) -> dict[str, dict]:
        with self._data_lock.gen_rlock():
            return {k: v.to_dict() for k, v in self._quotes.items()}

    def update_position(self, position: PositionSnapshot) -> None:
        with self._data_lock.gen_wlock():
            # F-027: 键含账户维度 —— 多账户同标的持仓不得互相覆盖
            key = f"{position.instrument_id}_{position.side}_{position.account_id}"
            if position.quantity == 0:
                self._positions.pop(key, None)
            else:
                self._positions[key] = position

    def get_all_positions(self) -> list[dict]:
        with self._data_lock.gen_rlock():
            return [p.to_dict() for p in self._positions.values()]

    def add_order_event(self, event: OrderEventRecord) -> None:
        with self._data_lock.gen_wlock():
            dedup_key = (event.order_id, event.status, event.timestamp_ns)
            if dedup_key in self._order_dedup_keys:
                return
            if len(self._order_dedup_queue) >= self._order_dedup_queue.maxlen:  # type: ignore[operator]
                evicted = self._order_dedup_queue.popleft()
                self._order_dedup_keys.discard(evicted)
            self._order_dedup_keys.add(dedup_key)
            self._order_dedup_queue.append(dedup_key)
            is_pending = event.status in (
                OrderEventType.SUBMITTED,
                OrderEventType.ACCEPTED,
                OrderEventType.PARTIALLY_FILLED,
            )
            is_terminal = event.status in (
                OrderEventType.FILLED,
                OrderEventType.CANCELED,
                OrderEventType.REJECTED,
                OrderEventType.EXPIRED,
            )
            if is_terminal:
                self._pending_orders.discard(event.order_id)
            elif is_pending:
                self._pending_orders.add(event.order_id)
            self._orders.append(event)

    def cleanup_stale_pending_orders(self, max_age_ns: int = 300_000_000_000) -> None:
        with self._data_lock.gen_wlock():
            if not self._pending_orders:
                return
            now_ns = time.time_ns()
            pending_order_ids = set(self._pending_orders)
            for event in reversed(self._orders):
                if event.order_id not in pending_order_ids:
                    continue
                if (
                    event.status
                    in (
                        OrderEventType.FILLED,
                        OrderEventType.CANCELED,
                        OrderEventType.REJECTED,
                        OrderEventType.EXPIRED,
                    )
                    or now_ns - event.timestamp_ns > max_age_ns
                ):
                    pending_order_ids.discard(event.order_id)
            self._pending_orders = pending_order_ids

    def get_recent_orders(self, limit: int = 200) -> list[dict]:
        max_limit = self._orders.maxlen or 5000
        limit = min(limit, max_limit)
        limit = max(limit, 1)
        with self._data_lock.gen_rlock():
            orders = list(islice(reversed(self._orders), limit))
            return [o.to_dict() for o in orders]

    def update_strategy(self, status: StrategyStatus) -> None:
        with self._data_lock.gen_wlock():
            self._strategies[status.strategy_id] = status

    def get_strategy(self, strategy_id: str) -> StrategyStatus | None:
        with self._data_lock.gen_rlock():
            s = self._strategies.get(strategy_id)
            if s is None:
                return None
            return replace(s, parameters=dict(s.parameters))

    def get_strategy_copy(self, strategy_id: str) -> StrategyStatus | None:
        """返回 StrategyStatus 的深拷贝（需要修改时使用）。"""
        with self._data_lock.gen_rlock():
            s = self._strategies.get(strategy_id)
            if s is None:
                return None
            return copy.deepcopy(s)

    def get_all_strategies(self) -> list[dict]:
        with self._data_lock.gen_rlock():
            return [s.to_dict() for s in self._strategies.values()]

    def add_equity_point(self, point: dict[str, Any]) -> None:
        with self._data_lock.gen_wlock():
            self._equity_curve.append(point)

    def get_equity_curve(self, points: int = 120) -> list[dict]:
        # 对外入参做上界钳制，避免 ?points=9999999 时放大序列化/内存占用。
        # 下界保底 1 条，避免 points<=0 时返回整个 deque（Python 切片 [-0:] 等价于全量）。
        max_points = self._equity_curve.maxlen or 1440
        points = min(points, max_points)
        points = max(points, 1)
        with self._data_lock.gen_rlock():
            return list(self._equity_curve)[-points:]

    def add_audit_log(self, entry: dict[str, Any]) -> None:
        with self._data_lock.gen_wlock():
            self._audit_log.append(entry)

    def get_audit_logs(self, limit: int = 100) -> list[dict]:
        max_limit = self._audit_log.maxlen or 1000
        limit = min(limit, max_limit)
        limit = max(limit, 1)
        with self._data_lock.gen_rlock():
            items = list(self._audit_log)
            items.reverse()
            return items[:limit]

    def update_engine_metrics(self, metrics: dict[str, Any]) -> None:
        with self._data_lock.gen_wlock():
            self._last_engine_metrics = dict(metrics)

    def get_engine_metrics(self) -> dict[str, Any]:
        with self._data_lock.gen_rlock():
            return dict(self._last_engine_metrics)

    def get_circuit_breaker_states(self) -> list[dict[str, Any]]:
        with self._data_lock.gen_rlock():
            metrics = self._last_engine_metrics
            breakers = metrics.get("circuit_breakers") if metrics else None
            if breakers and isinstance(breakers, list):
                return breakers
            return []

    def get_dashboard_summary(self) -> dict:
        with self._data_lock.gen_rlock():
            total_pnl = sum(_safe_float(s.total_pnl) for s in self._strategies.values())
            summary = {
                "quote_count": len(self._quotes),
                "position_count": len(self._positions),
                "pending_orders": len(self._pending_orders),
                "active_strategies": len(self._strategies),
                "total_pnl": _safe_float(round(total_pnl, 4)),
                "order_buffer_size": len(self._orders),
                "orders_today": 0,
            }
            if self._last_engine_metrics:
                # BUG-XTA-107 (XTA round1 审计 2026-08-19): available_cash = 真可用
                # （不含挂单冻结），与 cash（含冻结）并存透传，前端按语义取用。
                for k in (
                    "total_equity",
                    "cash",
                    "available_cash",
                    # DQ-XTA-8: 资金新鲜度时间戳透传（前端陈旧标注）
                    "fund_as_of",
                    "orders_today",
                    "equity",
                    "balance",
                ):
                    if k in self._last_engine_metrics:
                        summary[k] = _safe_float(self._last_engine_metrics[k])
            if "equity" not in summary and "total_equity" in summary:
                summary["equity"] = summary["total_equity"]
            return summary

    def get_positions(self) -> list[dict]:
        return self.get_all_positions()

    def get_strategies(self) -> list[dict]:
        return self.get_all_strategies()

    def get_daily_loss(self) -> float:
        with self._data_lock.gen_rlock():
            return _safe_float(self._last_engine_metrics.get("daily_loss", 0.0))

    def get_max_daily_loss(self) -> float | None:
        with self._data_lock.gen_rlock():
            val = self._last_engine_metrics.get("max_daily_loss")
            if val is not None:
                return _safe_float(val)
            return None

    def get_alert_manager_alerts(self) -> list[dict]:
        with self._data_lock.gen_rlock():
            alerts = self._last_engine_metrics.get("active_alerts")
            if alerts and isinstance(alerts, list):
                return alerts
            return []


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=DataStore._reset_instance)


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=256)


# ------------------------------------------------------------------
# 写操作命令请求 —— 用于 POST /api/commands/*
# ------------------------------------------------------------------
_INSTRUMENT_ID_PATTERN = r"^[A-Za-z0-9_\-]{1,32}\.(SH|SZ|BJ|SSE|SZSE|BJE|CFFEX|DCE|SHFE|CZCE|GFEX)$"

# S-007-followup：Web 端多账户路由用的 account_id 字段格式。
# 允许字母 / 数字 / 下划线 / 短横线 / 点；最长 64. 留空表示走 dispatcher 全局
# 兜底（S-007 注入的第一账户 callbacks）。保留字 "default" 在 dispatcher
# `_get_exec_callback` 内被显式跳过，等价于不带 account_id。
_ACCOUNT_ID_PATTERN = r"^[A-Za-z0-9_\-.]{1,64}$"


class CommandClosePositionRequest(BaseModel):
    """平仓请求。``quantity`` 缺省（None）表示全量平掉。"""

    symbol: str = Field(
        min_length=1,
        max_length=32,
        pattern=_INSTRUMENT_ID_PATTERN,
        description="合约/股票代码，如 600000.SH",
    )
    side: str = Field(pattern=r"^(LONG|SHORT|BUY_LONG|SELL_SHORT)$")
    quantity: int | None = Field(
        default=None, gt=0, le=10_000_000, description="平仓数量（股/手），None 表示全量"
    )
    account_id: str | None = Field(
        default=None,
        pattern=_ACCOUNT_ID_PATTERN,
        description=(
            "目标账户 ID(S-007-followup)。多账户场景下显式指定可精确路由到 "
            "dispatcher 的 _account_execs;留空走全局兜底(默认第一账户)。"
        ),
    )


class CommandReversePositionRequest(BaseModel):
    """反手请求 —— Engine 先平当前仓，再按反向开等量。"""

    symbol: str = Field(min_length=1, max_length=32, pattern=_INSTRUMENT_ID_PATTERN)
    current_side: str = Field(pattern=r"^(LONG|SHORT|BUY_LONG|SELL_SHORT)$")
    account_id: str | None = Field(
        default=None,
        pattern=_ACCOUNT_ID_PATTERN,
        description="目标账户 ID(S-007-followup)。详见 CommandClosePositionRequest.account_id.",
    )


class CommandStrategyRequest(BaseModel):
    """启停策略请求。``strategy_name`` 是 Engine 注册表的键。"""

    strategy_name: str = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z][a-zA-Z0-9_-]*$")


class CommandCancelOrderRequest(BaseModel):
    """撤单请求。"""

    order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    account_id: str | None = Field(
        default=None,
        pattern=_ACCOUNT_ID_PATTERN,
        description="目标账户 ID(S-007-followup)。详见 CommandClosePositionRequest.account_id.",
    )


class CommandSubmitOrderRequest(BaseModel):
    """下单请求。"""

    symbol: str = Field(
        min_length=1,
        max_length=32,
        pattern=_INSTRUMENT_ID_PATTERN,
        description="合约/股票代码，如 600000.SH",
    )
    side: str = Field(pattern=r"^(BUY|SELL)$")
    order_type: str = Field(pattern=r"^(LIMIT|MARKET|STOP_LOSS|STOP_PROFIT)$")
    # allow_inf_nan=False: Pydantic v2 默认放行 inf(gt=0 对 inf 恒真),
    # 行情缺失时路由层涨跌停检查被跳过, inf 价格会直达引擎下单链路。
    price: float | None = Field(
        default=None, gt=0, allow_inf_nan=False, description="限价单价格，市价单可省略"
    )
    quantity: int = Field(gt=0, le=10_000_000, description="下单数量（股）")
    account_id: str | None = Field(
        default=None,
        pattern=_ACCOUNT_ID_PATTERN,
        description="目标账户 ID(S-007-followup)。详见 CommandClosePositionRequest.account_id.",
    )
    # F-002 (2026-08-16)：Web UI 胖手指二次确认重提标记 —— 引擎 order_handler
    # 首次拒绝时返回 fat_finger_requires_confirmation，前端弹确认后带此标记重提。
    fat_finger_confirmed: bool = Field(
        default=False,
        description="胖手指保护触发后，用户已在 UI 二次确认继续下单",
    )
    # 24H-001 (2026-08-17)：重提须携带引擎拒绝 ack 下发的一次性确认令牌
    # (与账户/标的/数量绑定, 用后即焚) —— 仅凭自报布尔不再被引擎采信。
    fat_finger_confirm_token: str | None = Field(
        default=None,
        max_length=128,
        description="胖手指二次确认重提令牌(引擎首次拒绝 ack 的 fat_finger_confirm_token)",
    )

    @model_validator(mode="after")
    def validate_order_type_price(self) -> CommandSubmitOrderRequest:
        if self.order_type == "LIMIT" and self.price is None:
            raise ValueError("LIMIT order requires a price")
        if self.order_type in ("STOP_LOSS", "STOP_PROFIT") and self.price is None:
            raise ValueError(f"{self.order_type} order requires a price")
        if self.order_type == "MARKET" and self.price is not None:
            raise ValueError("MARKET order should not have a price")
        return self


# ------------------------------------------------------------------
# 读接口响应模型 —— 用于 GET /api/calendar/is_trading_now
# ------------------------------------------------------------------


class TradingCalendarOut(BaseModel):
    """交易日历查询响应（``extras.calendar_is_trading_now``）。

    字段与处理器 docstring 的 Response 契约一一对应；声明 ``response_model``
    后该端点的响应形状进入 OpenAPI 契约面（棘轮 ``response_model_debt`` 口径:
    未声明即形状零契约, 字段可静默增删改）。
    """

    date: str = Field(description="自然日 YYYY-MM-DD (Asia/Shanghai)")
    is_trading_day: bool = Field(description="当日是否 A 股交易日")
    is_trading_now: bool = Field(description="当前是否处于交易时段")
    session: str = Field(
        description="closed|pre_open|morning|lunch|afternoon|after_close",
    )


# ------------------------------------------------------------------
# 读接口响应模型 —— response_model_debt 清偿（extras / factor_research）
# ------------------------------------------------------------------


class FactorResearchAvailabilityOut(BaseModel):
    """``factor_research.factor_research_availability`` 响应（恒 200）。

    ``GET /api/factors/availability`` 处理器恒返回两键：``available`` +
    ``reason``（可用时为空串），本模型逐字对应。
    """

    available: bool = Field(description="因子研究重计算链是否可用")
    reason: str = Field(description="不可用原因；可用时为空串")


class CorporateActionsOut(BaseModel):
    """``extras.corporate_actions`` 响应。

    **键集分支相关**：成功 = ``{success, events, since, count}``（**无** ``error``）；
    查询不可用 = 上述键 + ``error``。故 ``error`` 声明可空并配合
    ``response_model_exclude_none=True`` 序列化 —— 成功分支绝不吐出
    ``error: null``（前端据 ``success`` 区分「台账故障」与「窗口内确无事件」）。

    ``events`` 用 ``list[dict[str, Any]]``：事件行结构由对账库 ``DailyTradeJournal``
    决定（``instrument_id`` / ``action_type`` / ``event_date`` / ``quantity_*`` /
    ``cash_impact`` / ``applied`` / ``recorded_at`` …），历史行可能带旧/额外键，
    逐字段建模会把未知键静默丢弃 ⇒ 保留原始行。
    """

    success: bool = Field(description="查询是否可用（False=台账不可用，非「无事件」）")
    events: list[dict[str, Any]] = Field(description="公司行为事件行（按事件日倒序，已截断）")
    since: str = Field(description="实际生效的起始归一日 YYYYMMDD")
    count: int = Field(description="返回事件条数")
    error: str | None = Field(default=None, description="success=False 时的不可用原因")


class ConditionalSimpleListOk(BaseModel):
    """简单条件单列表 —— 引擎正常分支（``handler.on_simple_conditional_list`` 成功）。"""

    success: Literal[True]
    orders: list[dict[str, Any]] = Field(description="条件单行（引擎账本行结构，保留原始键）")


class ConditionalSimpleListErr(BaseModel):
    """简单条件单列表 —— 引擎 fail-closed / 异常分支（``success=False`` + ``error``）。"""

    success: Literal[False]
    error: str


#: ``GET /api/conditional/simple`` 的**判别联合**响应模型。
#: 两分支键集互斥（成功无 ``error``、失败无 ``orders``）：用「单一模型 + 可空字段」
#: 会向成功分支注入 ``error: null``（破坏 ``== {"success": True, "orders": []}``
#: 精确等值断言）；用「含默认值 orders=[] 的宽模型」又会让失败分支凭空多出
#: ``orders: []``。联合模型逐分支对齐，两条路径都不改变既有形状。
ConditionalSimpleListOut = ConditionalSimpleListOk | ConditionalSimpleListErr


# ------------------------------------------------------------------
# 读接口响应模型 —— response_model_debt 清偿 2026-10-15 批（api / extras /
# backtest_universes）。口径同 ``TradingCalendarOut``：分支同键集 ⇒ 逐键建模；
# 键集随分支变 ⇒ 可空字段 + ``response_model_exclude_none=True``（缺键分支不吐
# null，见 ``CorporateActionsOut``）；行结构由引擎账本/外部数据决定者保留
# ``dict[str, Any]`` 原始行（逐字段建模会静默丢弃未知键）。
# ------------------------------------------------------------------


class AuthConfigOut(BaseModel):
    """``GET /api/auth/config`` 响应（公开端点，恒单键）。"""

    require_auth: bool = Field(description="中间件是否真正启用鉴权（config.auth_enabled）")


class AuthMeOut(BaseModel):
    """``GET /api/auth/me`` 响应（开鉴权走 token 用户，关鉴权走影子会话）。"""

    username: str = Field(description="当前用户名")
    role: str = Field(description="当前角色（viewer/admin/trader/operator）")


class AuthTokenOut(BaseModel):
    """``/api/auth/login`` 与 ``/api/auth/refresh`` 的 JSON 体（JSONResponse ⇒ 只进 OpenAPI 契约面）。"""

    access_token: str = Field(description="JWT 访问令牌")
    token_type: Literal["bearer"] = Field(description="OAuth 固定字面量")
    expires_in: int = Field(description="令牌有效期（秒）")
    expires_at: int = Field(description="服务端绝对过期时间戳（毫秒）")
    role: str = Field(description="令牌对应角色")
    must_change_password: bool = Field(
        default=False, description="P1-27：首登必须改密（true 时业务面 403，前端强制进改密页）"
    )


class LogoutOut(BaseModel):
    """``POST /api/auth/logout`` 的 JSON 体（JSONResponse，同上）。"""

    status: Literal["logged_out"] = Field(description="登出完成标记")


class SystemConfigOut(BaseModel):
    """``GET /api/system/config`` 响应（白名单脱敏六键，不含 jwt_secret/api_key_hash）。"""

    require_auth: bool = Field(description="配置的鉴权开关")
    is_production: bool = Field(description="是否生产环境")
    host: str = Field(description="监听地址")
    port: int = Field(description="监听端口")
    api_key_configured: bool = Field(description="是否已配置 API key")
    api_key_role: str = Field(description="API key 对应角色")


class EngineStatusOut(BaseModel):
    """``GET /api/commands/engine_status`` 响应（含 Engine 能力快照）。"""

    connected: bool = Field(description="Engine IPC 是否在线")
    ipc_bridge_active: bool = Field(description="本进程是否持有 IPC 桥")
    last_event_ts: float | None = Field(description="最后一次事件快照时间戳（桥缺失为 null）")
    capabilities: dict[str, Any] = Field(
        default_factory=dict, description="Engine 能力快照；桥未连接时为空/未知"
    )


class InvariantsOut(BaseModel):
    """``GET /api/system/invariants`` 响应（恒 degraded 段；零值列以 None 表示「未测」）。"""

    available: bool = Field(description="是否取到真实不变式快照（当前恒 False）")
    reason: str = Field(description="不可用原因")
    violation_count: int | None = Field(description="违规数；未测为 None")
    check_count: int | None = Field(description="检查项数；未测为 None")
    source: str = Field(description="数据来源标识")


class DeployStatusOut(BaseModel):
    """``GET /api/strategy/deploy/status`` 响应（恒两键，互斥真值）。"""

    allow_live_trading: bool = Field(description='MT_LIVE_TRADING_ALLOW 严格 == "1"')
    dry_run: bool = Field(description="未放行实盘 ⇒ dry-run")


class HistoricalSymbolsOut(BaseModel):
    """``GET /api/historical/symbols`` 响应（成功/降级同键集）。"""

    symbols: list[str] = Field(description="data/quotes 下已录制的 symbol 列表")


class HistoricalDatesOut(BaseModel):
    """``GET /api/historical/dates`` 响应（成功/降级同键集）。"""

    symbol: str = Field(description="查询的 symbol")
    dates: list[str] = Field(description="该 symbol 已录制的日期列表")


class TcaRecentOut(BaseModel):
    """``GET /api/tca/recent`` 响应（恒两键；对账库行结构保留原始键）。"""

    records: list[dict[str, Any]] = Field(
        description="最近 N 条 TCA 记录（按 finished_at_ms 降序）"
    )
    summary: dict[str, Any] = Field(description='当日汇总（查询失败降级为 {"count": 0}）')


class NavOut(BaseModel):
    """``GET /api/nav`` 响应。

    键集分支相关：成功 = ``{available, nav, equity, total_equity, source, ts}``
    （无 ``reason``）；降级 = 同键集换 ``reason`` 去 ``ts`` ⇒ 可空 + 剔 None。
    """

    available: bool = Field(description="是否取到真实净值（Engine metrics）")
    nav: float | None = Field(default=None, description="净值估值；不可用为 None")
    equity: float | None = Field(default=None, description="权益口径原值；缺失为 None")
    total_equity: float | None = Field(default=None, description="总权益口径原值；缺失为 None")
    source: str = Field(description="数据来源标识")
    reason: str | None = Field(default=None, description="available=False 时的原因")
    ts: int | None = Field(default=None, description="取数时间戳（秒）；不可用时无该键")


class PositionsPnlOut(BaseModel):
    """``GET /api/positions/pnl`` 响应（恒五键；逐仓行保留 DataStore 原始键）。"""

    available: bool = Field(description="是否取到 DataStore 快照")
    total_unrealized_pnl: float = Field(description="未实现盈亏合计（NaN/Inf 已归零兜底）")
    total_realized_pnl: float = Field(description="已实现盈亏合计（NaN/Inf 已归零兜底）")
    positions: list[dict[str, Any]] = Field(description="逐仓明细行")
    count: int = Field(description="明细行数")


class PreFlightOut(BaseModel):
    """``GET /api/system/pre_flight`` 响应。

    键集分支相关：失败 = ``{available, reason}`` 且**无** ts；成功 =
    ``{passed, checks, summary, ts}`` 且**无** available/reason ⇒ 可空 + 剔 None。
    ``checks`` 行由 ``PreFlightChecker.run_all()`` 结果对象决定，保留原始行。
    """

    available: bool | None = Field(default=None, description="失败分支：是否可用（成功分支无该键）")
    reason: str | None = Field(default=None, description="失败分支原因")
    passed: bool | None = Field(default=None, description="成功分支：FAIL 计数是否为 0")
    checks: list[dict[str, Any]] | None = Field(default=None, description="成功分支：逐项自检结果")
    summary: dict[str, int] | None = Field(
        default=None, description="成功分支：PASS/FAIL/WARN/SKIP 计数"
    )
    ts: int | None = Field(default=None, description="成功分支取数时间戳（秒）")


class BacktestPredefinedUniversesOut(BaseModel):
    """``GET /api/backtest/universes/predefined`` 响应。

    键集分支相关：成功 = ``{universes}``；降级 = ``{universes: [], error}``
    ⇒ 可空 ``error`` + 剔 None。universe 行保留 ``market.universes`` 原始键。
    """

    universes: list[dict[str, Any]] = Field(description="预定义 universe 列表（失败降级为空列表）")
    error: str | None = Field(default=None, description="查询失败时的脱敏错误标识")
