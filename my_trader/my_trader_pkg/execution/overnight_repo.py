"""隔夜预埋单数据结构与 SQLite 仓库 —— 从 ``overnight_orders`` 搬出（大文件棘轮拆分，2026-09-15）。

拆分缘由：执行域审计修复后 ``overnight_orders.py`` 回升超 ``python_large_files``
棘轮（1000 行）。本模块整体搬出「OvernightOrderStatus / OvernightOrder 数据结构 /
OvernightOrderRepo 持久化仓库」（**语义零改动**，仅搬运），``overnight_orders``
侧保留 import 再导出（同 ``overnight_timing`` 拆分先例），既有调用面与测试
monkeypatch 路径不受影响。
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.serializable_mixin import SerializableMixin

from .overnight_timing import _next_trading_date

logger = logging.getLogger(__name__)


class OvernightOrderStatus(str, Enum):
    """预埋单状态."""

    PENDING = "PENDING"  # 待提交
    # 资金安全中间态：提交柜台**之前**先落库为 SUBMITTING（脱离 PENDING）。
    # 含义=「正在提交 / 已发柜台但'已提交'终态尚未可靠落库」。load_pending()
    # 只捞 PENDING，故 SUBMITTING 行绝不会在引擎重启后被复活重复下单。
    # 详见 OvernightOrderManager._persist_submitting / _persist_submitted。
    SUBMITTING = "SUBMITTING"  # 提交中（资金安全中间态，需人工对账的兜底终态）
    SUBMITTED = "SUBMITTED"  # 已提交到柜台
    CANCELLED = "CANCELLED"  # 已取消
    ERROR = "ERROR"  # 提交失败
    EXPIRED = "EXPIRED"  # 过期未提交（BUG-03: 非当日 PENDING 不再永悬, 见 expire_stale_orders）


@dataclass
class OvernightOrder(SerializableMixin):
    """隔夜预埋单数据结构.

    Attributes
    ----------
    order_id : str
        预埋单唯一标识，自动生成 UUID4.
    instrument_id : str
        标的代码，如 "600519.SH".
    side : str
        买卖方向，"BUY" 或 "SELL".
    quantity : int
        订单数量（股；xtquant 官方 order_volume 以股为单位，见 docs/xttrader.md
        —— BUY 非整手会被整手闸拒，SELL 按股直发）.
    price : float | None
        限价单价格，None 表示市价单.
    order_type : str
        订单类型，"LIMIT" 或 "MARKET".
    status : OvernightOrderStatus
        当前状态.
    created_at : float
        创建时间（Unix 时间戳，秒）.
    submitted_at : float | None
        提交时间（Unix 时间戳，秒），未提交时为 None.
    error_message : str | None
        错误信息，提交失败时记录.
    trade_date : str
        预定交易日，格式 "YYYY-MM-DD".
    """

    order_id: str = field(default_factory=lambda: uuid_hex())
    instrument_id: str = ""
    side: str = "BUY"
    quantity: int = 0
    price: float | None = None
    order_type: str = "LIMIT"
    status: OvernightOrderStatus = OvernightOrderStatus.PENDING
    created_at: float = field(default_factory=time.time)
    submitted_at: float | None = None
    error_message: str | None = None
    trade_date: str = ""

    def __post_init__(self) -> None:
        if not self.trade_date:
            self.trade_date = _next_trading_date()

    # A-07 收敛 (2026-05-09): to_dict 由 SerializableMixin 提供 (Enum 自动 .value);
    # from_dict override 因需把 status 字符串还原为 Enum.
    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> OvernightOrder:
        d = dict(d)
        d["status"] = OvernightOrderStatus(d.get("status", "PENDING"))
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


# ---------------------------------------------------------------------------
# SQLite 持久化
# ---------------------------------------------------------------------------

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS overnight_orders (
    order_id        TEXT PRIMARY KEY,
    instrument_id   TEXT NOT NULL,
    side            TEXT NOT NULL,
    quantity        INTEGER NOT NULL,
    price           REAL,
    order_type      TEXT NOT NULL DEFAULT 'LIMIT',
    status          TEXT NOT NULL DEFAULT 'PENDING',
    created_at      REAL NOT NULL,
    submitted_at    REAL,
    error_message   TEXT,
    trade_date      TEXT NOT NULL,
    payload         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_overnight_status ON overnight_orders(status);
CREATE INDEX IF NOT EXISTS idx_overnight_trade_date ON overnight_orders(trade_date);
"""


def _ensure_table() -> None:
    """确保 overnight_orders 表存在."""
    from my_trader_pkg.engine.persistence import get_pool

    conn = get_pool().get()
    try:
        # conn.execute() 仅支持单条语句；需拆分后逐条执行
        stmts = [
            s.strip()
            for s in _CREATE_TABLE_SQL.split(";")
            if s.strip() and not s.strip().startswith("--")
        ]
        for stmt in stmts:
            conn.execute(stmt)
    finally:
        # _ConnectionPool.release() 释放的是**线程级缓存连接**, 不接受 conn 参数;
        # 误传 conn 会在 finally 里抛 TypeError(release() takes 1 positional arg but
        # 2 were given), 既掩盖 try 体内原异常, 又导致连接不被释放。
        get_pool().release()


class OvernightOrderRepo:
    """隔夜预埋单持久化仓库."""

    @staticmethod
    def upsert(order: OvernightOrder) -> None:
        """插入或更新一条预埋单."""
        from my_trader_pkg.engine.persistence import get_pool

        conn = get_pool().get()
        conn.execute(
            "INSERT INTO overnight_orders("
            "order_id, instrument_id, side, quantity, price, order_type, "
            "status, created_at, submitted_at, error_message, trade_date, payload"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(order_id) DO UPDATE SET "
            "status=excluded.status, submitted_at=excluded.submitted_at, "
            "error_message=excluded.error_message, payload=excluded.payload",
            (
                order.order_id,
                order.instrument_id,
                order.side,
                order.quantity,
                order.price,
                order.order_type,
                order.status.value,
                order.created_at,
                order.submitted_at,
                order.error_message,
                order.trade_date,
                json.dumps(order.to_dict(), separators=(",", ":"), allow_nan=False),
            ),
        )

    @staticmethod
    def delete(order_id: str) -> None:
        """删除一条预埋单."""
        from my_trader_pkg.engine.persistence import get_pool

        get_pool().get().execute("DELETE FROM overnight_orders WHERE order_id=?", (order_id,))

    @staticmethod
    def load_pending() -> list[OvernightOrder]:
        """加载所有 PENDING 状态的预埋单."""
        from my_trader_pkg.engine.persistence import get_pool

        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT payload FROM overnight_orders WHERE status='PENDING' ORDER BY created_at"
            )
            .fetchall()
        )
        result: list[OvernightOrder] = []
        for r in rows:
            try:
                result.append(OvernightOrder.from_dict(json.loads(r["payload"])))
            except (json.JSONDecodeError, TypeError, ValueError) as e:
                # G2-3 (执行域审计 2026-09-15): ValueError 一并入列 —— payload 内
                # status 字符串非法时 OvernightOrderStatus(...) 抛 ValueError，
                # 原异常清单漏捕会把「单行坏数据」放大成「整批弃载」。
                logger.warning("OvernightOrderRepo.load_pending 行解析失败(跳行): %s", e)
        return result

    @staticmethod
    def load_by_trade_date(trade_date: str) -> list[OvernightOrder]:
        """加载指定交易日的所有预埋单.

        表从未建过时视作"无隔夜单"返回空列表（语义同 load_all）.
        """
        from my_trader_pkg.engine.persistence import get_pool

        try:
            rows = (
                get_pool()
                .get()
                .execute(
                    "SELECT payload FROM overnight_orders WHERE trade_date=? ORDER BY created_at",
                    (trade_date,),
                )
                .fetchall()
            )
        except sqlite3.OperationalError as e:
            if "no such table" in str(e).lower():
                return []
            raise
        result: list[OvernightOrder] = []
        for r in rows:
            try:
                result.append(OvernightOrder.from_dict(json.loads(r["payload"])))
            except (json.JSONDecodeError, TypeError, ValueError) as e:
                logger.warning("OvernightOrderRepo.load_by_trade_date 行解析失败(跳行): %s", e)
        return result

    @staticmethod
    def load_all() -> list[OvernightOrder]:
        """加载所有预埋单（含历史）.

        表从未建过（生产上从未持久化过隔夜单）时视作"无隔夜单"返回空列表，
        避免只读查询路径（如 query_overnight_orders 工具）直接抛异常.
        """
        from my_trader_pkg.engine.persistence import get_pool

        try:
            rows = (
                get_pool()
                .get()
                .execute("SELECT payload FROM overnight_orders ORDER BY created_at DESC")
                .fetchall()
            )
        except sqlite3.OperationalError as e:
            if "no such table" in str(e).lower():
                return []
            raise
        result: list[OvernightOrder] = []
        for r in rows:
            try:
                result.append(OvernightOrder.from_dict(json.loads(r["payload"])))
            except (json.JSONDecodeError, TypeError, ValueError) as e:
                logger.warning("OvernightOrderRepo.load_all 行解析失败(跳行): %s", e)
        return result

    @staticmethod
    def update_status(
        order_id: str,
        status: OvernightOrderStatus,
        submitted_at: float | None = None,
        error_message: str | None = None,
    ) -> None:
        """更新预埋单状态."""
        from my_trader_pkg.engine.persistence import get_pool

        conn = get_pool().get()
        # 先读取 payload
        row = conn.execute(
            "SELECT payload FROM overnight_orders WHERE order_id=?", (order_id,)
        ).fetchone()
        if row is None:
            logger.warning(f"更新预埋单状态失败：未找到 order_id={order_id}")
            return
        try:
            order = OvernightOrder.from_dict(json.loads(row["payload"]))
        except (json.JSONDecodeError, TypeError) as e:
            # ValueError **不得**在此吞掉 (2026-09-16 增量审计 F3): from_dict 内
            # OvernightOrderStatus(d.get("status", "PENDING")) 是枚举查值, status 为
            # 枚举外值 (版本迁移遗留 / 回滚期新版本写入) 时抛 ValueError。一并吞掉会
            # 静默 return, 使调用方的「撤销持久化失败绝不静默」安全网永不进入 ——
            # overnight_orders.cancel_order 设计为 except Exception → 回滚内存撤销态
            # 并向上抛 (否则 DB 行仍 PENDING, 重启 load_pending() 会"复活"该单在
            # 09:24:55 集合竞价自动提交)。保持 JSONDecodeError/TypeError 吞掉是原意
            # (载荷损坏行跳过), ValueError 属"状态语义损坏", 必须让调用方感知。
            logger.warning(
                "OvernightOrderRepo.update_status JSON 解析失败 (order_id=%s): %s", order_id, e
            )
            return
        order.status = status
        if submitted_at is not None:
            order.submitted_at = submitted_at
        if error_message is not None:
            order.error_message = error_message
        # 写回
        OvernightOrderRepo.upsert(order)

    @staticmethod
    def purge_older_than(keep_days: int = 30) -> int:
        """清理 N 天前的非 PENDING 预埋单."""
        from my_trader_pkg.engine.persistence import get_pool

        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM overnight_orders "
                "WHERE status != 'PENDING' "
                "AND julianday('now') - julianday(trade_date) > ?",
                (keep_days,),
            )
        )
        return cur.rowcount
