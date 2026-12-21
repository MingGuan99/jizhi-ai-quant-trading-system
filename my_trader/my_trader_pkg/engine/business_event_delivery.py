"""项目业务事实交付：公开订单历史补交，SQLite 保存事实及独立消费回执。

不推导订单状态、不确认 NT 入账。调用方仅提交官方事件，消费者必须按事件身份幂等。
位置状态另由权威完整快照恢复，不能把最终仓位转换成逐笔成交。
"""

from __future__ import annotations

import json
import inspect
import logging
import math
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from nautilus_trader import model

logger = logging.getLogger(__name__)

# 回放重建会按当前运行身份重新生成、但不属于业务事实的字段：
# - strategy_id / position_id 由 NT 启动对账按当前 external_order_claim 认领得出；
# - ts_init 是本次回放的本地生成时刻，不是成交时刻；
# - OrderInitialized 的 ts_event 同样取重新物化时刻，OrderAccepted/OrderFilled 的
#   ts_event 仍取交易所时间，必须保留为业务字段。
# 其余字段（委托、成交、数量、价格、交易所时间等）仍须逐字段一致，否则急停。
_REPLAY_RUN_FIELDS: dict[str, tuple[str, ...]] = {
    "OrderInitialized": ("strategy_id", "ts_event", "ts_init"),
    "OrderAccepted": ("strategy_id", "ts_init"),
    "OrderFilled": ("position_id", "strategy_id", "ts_init"),
}
_REPLAY_RUN_FIELDS_DEFAULT = ("strategy_id", "ts_init")


class DeliveryIncomplete(RuntimeError):
    """事实已保存，但一个或多个消费者尚未确认。"""


def _lazy_result(result: Any) -> bool:
    """消费者是否只返回了生成器/异步生成器（函数体从未执行）。

    生成器函数被当普通函数调用时只创建迭代器，函数体一行未跑；若按「非 False 即
    成功」写回执，会把未消费的事实永久标成已交付。此类返回值必须按未确认处理。
    """
    return inspect.isgenerator(result) or inspect.isasyncgen(result)


def _discard_lazy(result: Any) -> None:
    """尽量释放未执行的迭代器，避免悬挂告警；异步生成器交给其事件循环终结。"""
    if inspect.isgenerator(result):
        result.close()


class BusinessEventDelivery:
    """一个引擎实例持有一个入口；所有操作由其所属事件循环串行调用。

    事实落盘后才投递。回执只表示该消费者返回成功，不表示其它消费者成功；
    消费成功到回执提交之间崩溃可能重发，故不声称传输 exactly-once。
    """

    def __init__(self, path: str | Path) -> None:
        self._db = sqlite3.connect(path, isolation_level=None, timeout=30.0)
        # Windows 上进程被强制终止后，SQLite 的 -wal/-shm 句柄释放存在短暂竞态。
        # 恢复必须保留 fail-closed 语义，但对明确的瞬态 I/O/锁错误做有界退避，
        # 避免把已提交事实误报成不可恢复；其它数据库错误仍立即抛出。
        for attempt in range(5):
            try:
                self._db.execute("PRAGMA journal_mode=WAL")
                break
            except sqlite3.OperationalError as exc:
                message = str(exc).lower()
                transient = (
                    "disk i/o error" in message
                    or "database is locked" in message
                    or "database table is locked" in message
                )
                if not transient or attempt == 4:
                    raise
                time.sleep(0.05 * (2**attempt))
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS business_order_fact (
                sequence INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS business_order_receipt (
                event_id TEXT NOT NULL,
                consumer TEXT NOT NULL,
                PRIMARY KEY (event_id, consumer)
            );
            CREATE TABLE IF NOT EXISTS business_delivery_state (
                namespace TEXT NOT NULL, key TEXT NOT NULL, payload TEXT NOT NULL,
                PRIMARY KEY(namespace, key)
            );
            CREATE TABLE IF NOT EXISTS business_order_context (
                event_id TEXT PRIMARY KEY, replayed INTEGER NOT NULL
            );
            """
        )
        self._consumers: dict[str, Callable[[Any], bool | None]] = {}
        self._delivering = False
        self.source: Any = None
        self.is_replaying = False
        self._live_only: dict[str, int] = {}
        self._position_consumers: dict[str, Callable[[Any], Any]] = {}
        self._history_counts: dict[str, int] = {}
        self._retiring: set[str] = set()

    def subscribe(self, name: str, handler: Callable[[Any], Any], *, replay: bool = True) -> None:
        """名称跨重启稳定；重复注册拒绝，防同一业务存在两个写者。"""
        if name in self._retiring:
            self._retiring.remove(name)
            self._consumers.pop(name, None)
        if not name.strip() or name in self._consumers:
            raise ValueError(f"业务消费者名称为空或重复: {name!r}")
        self._consumers[name] = handler
        self.save_state("required-consumers", name, True)
        if not replay:
            self._live_only[name] = self._db.execute(
                "SELECT COALESCE(MAX(sequence),0) FROM business_order_fact"
            ).fetchone()[0]

    def unsubscribe(self, name: str) -> None:
        # NT先停止Actor再停止Strategy；最后取消/平仓仍需交付，关闭数据库时统一退订。
        self._retiring.add(name)

    def subscribe_positions(self, name: str, handler: Callable[[Any], Any]) -> None:
        retiring = f"position:{name}"
        if retiring in self._retiring:
            self._retiring.remove(retiring)
            self._position_consumers.pop(name, None)
        if not name.strip() or name in self._position_consumers:
            raise ValueError(f"持仓消费者名称为空或重复: {name!r}")
        self._position_consumers[name] = handler
        self.save_state("required-consumers", retiring, True)

    def unsubscribe_positions(self, name: str) -> None:
        self._retiring.add(f"position:{name}")

    def save_state(self, namespace: str, key: str, payload: Any) -> None:
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        self._db.execute(
            "INSERT INTO business_delivery_state VALUES(?,?,?) "
            "ON CONFLICT(namespace,key) DO UPDATE SET payload=excluded.payload",
            (namespace, key, encoded),
        )

    def load_state(self, namespace: str, key: str) -> Any:
        row = self._db.execute(
            "SELECT payload FROM business_delivery_state WHERE namespace=? AND key=?",
            (namespace, key),
        ).fetchone()
        return json.loads(row[0]) if row else None

    def list_state(self, namespace: str) -> dict[str, Any]:
        return {
            key: json.loads(value)
            for key, value in self._db.execute(
                "SELECT key,payload FROM business_delivery_state WHERE namespace=? ORDER BY key",
                (namespace,),
            )
        }

    def record(self, event: Any, *, replayed: bool = False) -> str:
        """只保存官方可往返序列化的订单事件；同身份内容冲突拒绝。

        启动对账会把券商历史成交重新生成为官方事件：事件号可以稳定（取自归档
        report_id），但 NT 按当前 ``external_order_claim`` 重新认领归属，并写入本次
        回放时刻。因此 ``replayed=True`` 时，仅 ``strategy_id`` / ``position_id`` /
        ``ts_init`` 允许与已落盘事实不同，其余字段仍须逐字段一致；不一致照旧
        fail-closed。原事实与归属保持不变，漂移登记到
        ``business_delivery_state`` 供审计。
        """
        event_type = type(event).__name__
        cls = getattr(model, event_type, None)
        if not event_type.startswith("Order") or cls is not type(event):
            raise TypeError(f"非官方订单事件: {event_type}")
        payload = cls.to_dict(event)
        event_id = str(payload.get("event_id") or "")
        if not event_id:
            raise ValueError("订单事件缺少 event_id")
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        previous = self._db.execute(
            "SELECT event_type, payload FROM business_order_fact WHERE event_id=?", (event_id,)
        ).fetchone()
        if previous is not None:
            if previous == (event_type, encoded):
                return event_id
            if replayed:
                drift = self._replay_identity_drift(event_type, previous[0], previous[1], payload)
                if drift is not None:
                    if drift:
                        self._audit_replay_identity(
                            event_id, event_type, drift, canonical_id=event_id
                        )
                    return event_id
            raise ValueError(f"订单事件身份冲突: {event_id}")
        # 在落库前验证公开反序列化，避免保存无法恢复的事实。
        cls.from_dict(payload)
        self._db.execute(
            "INSERT INTO business_order_fact(event_id, event_type, payload) VALUES (?, ?, ?)",
            (event_id, event_type, encoded),
        )
        self._db.execute(
            "INSERT INTO business_order_context VALUES(?,?)", (event_id, int(replayed))
        )
        return event_id

    @staticmethod
    def _replay_run_fields(event_type: str) -> tuple[str, ...]:
        return _REPLAY_RUN_FIELDS.get(event_type, _REPLAY_RUN_FIELDS_DEFAULT)

    def _replay_identity_drift(
        self, event_type: str, previous_type: str, previous_payload: str, payload: dict[str, Any]
    ) -> dict[str, dict[str, Any]] | None:
        """返回允许的回放身份漂移（可为空）；除运行期字段外任一差异都返回 None。"""
        if previous_type != event_type:
            return None
        previous = json.loads(previous_payload)
        run_fields = self._replay_run_fields(event_type)
        ignored = set(run_fields) | {"event_id"}
        if {key: value for key, value in previous.items() if key not in ignored} != {
            key: value for key, value in payload.items() if key not in ignored
        }:
            return None
        return {
            field: {"recorded": previous.get(field), "replayed": payload.get(field)}
            for field in run_fields
            if previous.get(field) != payload.get(field)
        }

    def _audit_replay_identity(
        self,
        event_id: str,
        event_type: str,
        drift: dict[str, dict[str, Any]],
        *,
        canonical_id: str,
    ) -> None:
        """登记回放身份漂移；不修改已落盘事实。"""
        namespace = "replay-identity-drift"
        previous = self.load_state(namespace, event_id) or {}
        payload = {
            "event_type": event_type,
            "canonical_event_id": canonical_id,
            "count": int(previous.get("count", 0)) + 1,
            "canonical": {field: values["recorded"] for field, values in drift.items()},
            "last_observed": {field: values["replayed"] for field, values in drift.items()},
        }
        self.save_state(namespace, event_id, payload)
        logger.warning(
            "回放事件身份漂移已登记并保留原事实: %s %s -> %s observed=%s",
            event_type,
            event_id,
            canonical_id,
            payload["last_observed"],
        )

    def catch_up(self, cache: Any) -> None:
        """补读所有订单，包含已停止策略与无 owner；不只读取 open orders。

        本方法不解释事件相对于当前订单的中间状态。历史事件交付使用原始事实，
        当前累计状态由消费者另外读取。查询失败传播，不能当成空历史成功。
        """
        orders = cache.orders()
        missing = set(self._history_counts) - {str(order.client_order_id) for order in orders}
        if missing:
            raise DeliveryIncomplete(f"补交完成前缓存订单被清理: {sorted(missing)}")
        for order in orders:
            self.capture_order(order, replayed=True)
        self.deliver()

    def capture_order(self, order: Any, *, replayed: bool) -> None:
        """使用原生事件序列，避免specific回调重入造成通用回调先后倒置。"""
        key = str(order.client_order_id)
        self.save_state("order-specs", key, order.to_dict())
        history = order.events()
        if history and type(history[0]).__name__ == "OrderInitialized":
            self.save_state("order-init-events", key, type(history[0]).to_dict(history[0]))
        count = order.event_count
        previous = self._history_counts.get(key, 0)
        if count < previous:
            raise DeliveryIncomplete(f"尚需核对的订单历史被清理: {key}")
        if count != previous:
            for event in order.events()[previous:]:
                self.record(event, replayed=replayed)
            self._history_counts[key] = count

    def order_events(self, order_id: str, until: str) -> list[Any]:
        events: list[Any] = []
        for event_id, event_type, payload in self._db.execute(
            "SELECT event_id,event_type,payload FROM business_order_fact "
            "WHERE json_extract(payload,'$.client_order_id')=? ORDER BY sequence",
            (order_id,),
        ):
            events.append(getattr(model, event_type).from_dict(json.loads(payload)))
            if event_id == until:
                return events
        raise DeliveryIncomplete(f"订单事实历史不完整: {order_id}/{until}")

    def order_events_all(self, order_id: str) -> list[Any]:
        """返回已落盘订单的完整官方事件历史，供重连恢复查询使用。"""
        rows = self._db.execute(
            "SELECT event_type,payload FROM business_order_fact "
            "WHERE json_extract(payload,'$.client_order_id')=? ORDER BY sequence",
            (order_id,),
        ).fetchall()
        return [
            getattr(model, event_type).from_dict(json.loads(payload))
            for event_type, payload in rows
        ]

    def _pending_rows(self, name: str) -> list[Any]:
        return self._db.execute(
            "SELECT f.event_id,f.event_type,f.payload,COALESCE(c.replayed,1) "
            "FROM business_order_fact f LEFT JOIN business_order_context c USING(event_id) "
            "WHERE NOT EXISTS (SELECT 1 FROM business_order_receipt r "
            "WHERE r.event_id=f.event_id AND r.consumer=?) "
            "AND (? IS NULL OR (f.sequence>? AND c.replayed=0)) ORDER BY f.sequence",
            (name, self._live_only.get(name), self._live_only.get(name)),
        ).fetchall()

    def _receipt(self, event_id: str, name: str) -> None:
        self._db.execute(
            "INSERT INTO business_order_receipt(event_id, consumer) VALUES (?, ?)", (event_id, name)
        )

    def update_position(self, payload: dict[str, Any]) -> None:
        """保存权威持仓快照，并拒绝无法审计的身份/数量。

        位置快照是冷启动后唯一可恢复的持仓事实；空身份或非有限数量一旦
        落盘，重启时无法区分「同一持仓」与「新持仓」，也会让结算报告把
        错误数据当作零仓。只校验跨入口稳定的基础字段，保留旧消费者可选
        扩展字段的兼容性。
        """
        if not isinstance(payload, dict):
            raise TypeError("持仓事实必须是对象")
        raw_key = payload.get("position_id")
        if not isinstance(raw_key, str):
            raise TypeError("持仓事实 position_id 必须是字符串")
        key = raw_key.strip()
        if not key:
            raise ValueError("持仓事实缺少 position_id")
        for field in ("quantity", "signed_qty", "avg_px_open"):
            if field not in payload:
                continue
            value = payload[field]
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f"持仓字段 {field} 必须为数字")
            if not math.isfinite(float(value)):
                raise ValueError(f"持仓字段 {field} 必须为有限数")
        self.save_state("positions", key, payload)

    def _deliver_positions(self) -> None:
        failures: list[str] = []
        for name, handler in tuple(self._position_consumers.items()):
            for key, payload in self.list_state("positions").items():
                if self.load_state(f"position-receipt:{name}", key) == payload:
                    continue
                try:
                    result = handler(payload)
                    if inspect.isawaitable(result):
                        if inspect.iscoroutine(result):
                            result.close()
                        raise DeliveryIncomplete("持仓消费者必须同步确认")
                    if _lazy_result(result):
                        _discard_lazy(result)
                        raise DeliveryIncomplete("持仓消费者返回生成器而非确认，函数体未执行")
                    if result is False:
                        raise DeliveryIncomplete("持仓消费者未确认")
                    self.save_state(f"position-receipt:{name}", key, payload)
                except Exception as exc:
                    logger.error("业务持仓消费者交付失败: %s/%s", name, key, exc_info=True)
                    failures.append(f"{name}/{key}: {exc}")
        if failures:
            raise DeliveryIncomplete("; ".join(failures))

    def deliver(self) -> None:
        """按保存顺序补交，每个消费者内部保持顺序；失败不阻止其它消费者。"""
        if self._delivering:
            return
        self._delivering = True
        failures: list[str] = []
        try:
            for name, handler in tuple(self._consumers.items()):
                if inspect.iscoroutinefunction(handler):
                    continue
                for event_id, event_type, payload, replayed in self._pending_rows(name):
                    try:
                        self.is_replaying = bool(replayed)
                        event = getattr(model, event_type).from_dict(json.loads(payload))
                        result = handler(event)
                        if inspect.isawaitable(result):
                            if inspect.iscoroutine(result):
                                result.close()
                            raise DeliveryIncomplete("异步消费者须使用 deliver_async")
                        if _lazy_result(result):
                            _discard_lazy(result)
                            raise DeliveryIncomplete("消费者返回生成器而非确认，函数体未执行")
                        if result is False:
                            raise DeliveryIncomplete("消费者未确认")
                        self._receipt(event_id, name)
                    except Exception as exc:
                        logger.error("业务消费者交付失败: %s/%s", name, event_id, exc_info=True)
                        failures.append(f"{name}/{event_id}: {type(exc).__name__}: {exc}")
                        break
            try:
                self._deliver_positions()
            except DeliveryIncomplete as exc:
                failures.append(str(exc))
        finally:
            self._delivering = False
            self.is_replaying = False
        if failures:
            raise DeliveryIncomplete("; ".join(failures))

    async def deliver_async(self) -> None:
        """独立消费完成才写回执；任何消费者失败不饿死其它消费者。"""
        failures: list[str] = []
        try:
            self.deliver()
        except DeliveryIncomplete as exc:
            failures.append(str(exc))
        if self._delivering:
            return
        self._delivering = True
        try:
            for name, handler in tuple(self._consumers.items()):
                if not inspect.iscoroutinefunction(handler):
                    continue
                for event_id, event_type, payload, replayed in self._pending_rows(name):
                    try:
                        self.is_replaying = bool(replayed)
                        result = await handler(
                            getattr(model, event_type).from_dict(json.loads(payload))
                        )
                        if inspect.isasyncgen(result):
                            await result.aclose()
                            raise DeliveryIncomplete("异步消费者返回生成器而非确认，函数体未执行")
                        if inspect.isgenerator(result):
                            result.close()
                            raise DeliveryIncomplete("异步消费者返回生成器而非确认，函数体未执行")
                        if result is False:
                            raise DeliveryIncomplete("异步消费者未确认")
                        self._receipt(event_id, name)
                    except Exception as exc:
                        logger.error("业务异步消费者交付失败: %s/%s", name, event_id, exc_info=True)
                        failures.append(f"{name}/{event_id}: {exc}")
                        break
        finally:
            self._delivering = False
            self.is_replaying = False
        if failures:
            raise DeliveryIncomplete("; ".join(failures))

    def pending(self, name: str) -> int:
        if name not in self._consumers:
            raise KeyError(name)
        return len(self._pending_rows(name))

    def assert_drained(self) -> None:
        pending = {name: self.pending(name) for name in self._consumers if self.pending(name)}
        required = set(self.list_state("required-consumers"))
        registered = set(self._consumers) | {
            f"position:{name}" for name in self._position_consumers
        }
        missing = required - registered
        if missing:
            raise DeliveryIncomplete(f"耐久事实消费者尚未重新装配: {sorted(missing)}")
        position_pending = {
            f"position:{name}": [
                key
                for key, payload in self.list_state("positions").items()
                if self.load_state(f"position-receipt:{name}", key) != payload
            ]
            for name in self._position_consumers
        }
        position_pending = {name: keys for name, keys in position_pending.items() if keys}
        if pending or position_pending or self._delivering:
            raise DeliveryIncomplete(f"业务消费尚未排空: {pending}")

    def close(self) -> None:
        """关闭不冒充排空；调用方必须先核对消费者 pending。"""
        self._db.close()
