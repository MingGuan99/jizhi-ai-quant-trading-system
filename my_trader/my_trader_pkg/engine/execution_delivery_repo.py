"""成交事实耐久账本（rc7 SPEC §6.2/§6.3/§6.6 的离线可验证核心）。

设计要点
--------
- 复用 ``my_trader_pkg.engine.persistence.get_pool()`` 的同一状态库连接池；
  首次使用时以 ``CREATE TABLE IF NOT EXISTS`` 幂等建表，不改 ``persistence.py``。
- 事实身份唯一键 = 七元组（namespace/account_type/account_id/trading_day/venue/order/trade）；
  client_order_id、策略名、run_id 等映射字段不参与身份，改名/重启不产生新事实。
- 同一事实只分配一个 NT TradeId；重复只返回 duplicate=True，指纹冲突隔离不覆盖。
- 阶段单调前进，同阶段/回退返回 False；费用按 (fact_key, correction_version) 只施加差额。
- 所有写显式 BEGIN IMMEDIATE/COMMIT；DB 不可用抛 DeliveryDbUnavailable（fail-closed）。
金额/价格一律以 Decimal 安全字符串落库，禁止 float 进入持久层。
契约类型、DDL 与 schema 常量见 ``execution_delivery_schema``（本模块 re-export）。
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from decimal import Decimal
from typing import Any

from my_trader_pkg.engine.execution_delivery_schema import (
    DELIVERY_SCHEMA_VERSION,
    FEE_COLUMN_MIGRATIONS,
    FEE_STATUSES,
    _FEE_STATUS_RANK,
    DeliveryDbUnavailable,
    FactRecord,
    TradeFact,
    _SCHEMA_STATEMENTS,
    _TABLE_PREFIX,
    _canonical_decimal,
    _dumps,
    _fingerprint_json,
    _row_get,
    _validate_explicit_trade_id,
    trade_id_for,
)
from my_trader_pkg.execution.fee_finality import DerivedFeeMixin

logger = logging.getLogger(__name__)

#: 成交确认阶段机（严格按 SPEC §6.3 顺序）。
STAGES: tuple[str, ...] = (
    "RECEIVED",
    "FACT_DURABLE",
    "NT_ENQUEUED",
    "NT_ORDER_CONFIRMED",
    "ECONOMIC_COVERAGE_CONFIRMED",
    "PARTICIPANTS_CONFIRMED",
    "RESERVES_CONFIRMED",
    "COMPLETE",
)

_STAGE_INDEX: dict[str, int] = {stage: index for index, stage in enumerate(STAGES)}


class ExecutionDeliveryRepo(DerivedFeeMixin):
    """成交事实耐久账本（SQLite，同 ``hx_state.db``）。

    参数
    ----
    pool :
        任意提供 ``.get() -> sqlite3.Connection`` 的连接池；``None`` 时惰性
        使用 ``persistence.get_pool()``（推荐生产用法）。
    clock :
        返回纳秒整数的时间源；测试可注入假时钟，默认 ``time.time_ns``。
    """

    def __init__(
        self,
        pool: Any | None = None,
        *,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._explicit_pool = pool
        self._clock = clock if clock is not None else time.time_ns
        self._schema_guard = threading.Lock()
        self._schema_ready = False

    # ── 基础设施 ──
    def _now_ns(self) -> int:
        return int(self._clock())

    def _pool_obj(self) -> Any:
        if self._explicit_pool is not None:
            return self._explicit_pool
        from my_trader_pkg.engine.persistence import get_pool

        return get_pool()

    def _conn(self) -> Any:
        try:
            return self._pool_obj().get()
        except (sqlite3.Error, OSError) as exc:
            raise DeliveryDbUnavailable(f"状态库不可用（获取连接失败）: {exc}") from exc

    def ensure_schema(self) -> None:
        if self._schema_ready:
            return
        with self._schema_guard:
            if bool(self._schema_ready):  # 双检锁：bool() 阻断 mypy 属性窄化（并发下可能已置位）
                return
            conn = self._conn()
            try:
                for statement in _SCHEMA_STATEMENTS:
                    conn.execute(statement)
                conn.execute("BEGIN IMMEDIATE")  # 写锁内重读 PRAGMA，避免并发 ALTER 竞态
                try:
                    existing_columns = {
                        str(_row_get(row, "name", 1))
                        for row in conn.execute("PRAGMA table_info(execution_delivery_fact)")
                    }
                    for column, ddl in FEE_COLUMN_MIGRATIONS:
                        if column not in existing_columns:
                            ddl_sql = "ALTER TABLE execution_delivery_fact ADD COLUMN "
                            ddl_sql += column + " " + ddl
                            conn.execute(ddl_sql)
                    conn.execute(
                        "INSERT INTO execution_delivery_meta(key, value) VALUES (?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        ("schema_version", str(int(DELIVERY_SCHEMA_VERSION))),
                    )
                except BaseException:
                    with contextlib.suppress(sqlite3.Error, OSError):
                        conn.execute("ROLLBACK")
                    raise
                else:
                    conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                raise DeliveryDbUnavailable(f"状态库不可用（初始化成交交付表失败）: {exc}") from exc
            self._schema_ready = True

    def _meta_value(self, key: str) -> str | None:
        row = self._query_one("SELECT value FROM execution_delivery_meta WHERE key=?", (key,))
        if row is None:
            return None
        return str(_row_get(row, "value", 0))

    def schema_snapshot(self) -> dict[str, Any]:
        """成交交付自建表的 schema 快照（G6 候选安装树核对用）。

        返回 ``{"schema_version": int, "tables": [...], "indexes": [...]}``；
        表/索引名按字典序稳定排序，重复调用结果一致（DDL 幂等）。
        """
        self.ensure_schema()
        raw_version = self._meta_value("schema_version")
        try:
            schema_version = int(raw_version) if raw_version is not None else -1
        except (TypeError, ValueError) as exc:
            raise DeliveryDbUnavailable(f"状态库 schema_version 非法: {raw_version!r}") from exc
        rows = self._query(
            "SELECT type, name FROM sqlite_master "
            "WHERE (name LIKE ? OR name LIKE ?) AND type IN ('table', 'index')",
            (_TABLE_PREFIX + "%", "idx_exec_delivery_%"),
        )
        tables: list[str] = []
        indexes: list[str] = []
        for row in rows:
            object_type = str(_row_get(row, "type", 0))
            name = str(_row_get(row, "name", 1))
            if object_type == "table":
                tables.append(name)
            elif object_type == "index":
                indexes.append(name)
        return {
            "schema_version": schema_version,
            "tables": sorted(tables),
            "indexes": sorted(indexes),
        }

    @contextlib.contextmanager
    def _transaction(self) -> Iterator[Any]:
        self.ensure_schema()
        conn = self._conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
        except (sqlite3.Error, OSError) as exc:
            raise DeliveryDbUnavailable(f"状态库不可用（开启事务失败）: {exc}") from exc
        try:
            yield conn
        except (sqlite3.Error, OSError) as exc:
            with contextlib.suppress(sqlite3.Error, OSError):
                conn.execute("ROLLBACK")
            raise DeliveryDbUnavailable(f"状态库不可用（事务执行失败）: {exc}") from exc
        except BaseException:
            with contextlib.suppress(sqlite3.Error, OSError):
                conn.execute("ROLLBACK")
            raise
        else:
            try:
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                with contextlib.suppress(sqlite3.Error, OSError):
                    conn.execute("ROLLBACK")
                raise DeliveryDbUnavailable(f"状态库不可用（提交事务失败）: {exc}") from exc

    def _query(self, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
        self.ensure_schema()
        conn = self._conn()
        try:
            return list(conn.execute(sql, params).fetchall())
        except (sqlite3.Error, OSError) as exc:
            raise DeliveryDbUnavailable(f"状态库不可用（查询失败）: {exc}") from exc

    def _query_one(self, sql: str, params: tuple[Any, ...] = ()) -> Any | None:
        rows = self._query(sql, params)
        return rows[0] if rows else None

    @staticmethod
    def _stage_index(stage: str, *, fact_key: str) -> int:
        try:
            return _STAGE_INDEX[stage]
        except KeyError:
            raise DeliveryDbUnavailable(
                f"状态库阶段值非法（fact_key={fact_key}, stage={stage!r}）"
            ) from None

    def close(self) -> None:
        """关闭本实例显式注入的连接池（崩溃/重启注入用；全局池不由此关闭）。"""
        if self._explicit_pool is not None:
            with contextlib.suppress(Exception):
                self._explicit_pool.close_all()
            self._schema_ready = False

    # ── 事实写入 ──
    def record_fact(self, fact: TradeFact, *, trade_id: str | None = None) -> FactRecord:
        """耐久记录一笔柜台成交事实（幂等 + 指纹冲突隔离）。

        TradeId 语义（SPEC §6.2）：``trade_id=None`` 用确定性默认映射；显式稳定 id
        首写胜出并持久化（同一 fact_key 传不同 id 抛 ValueError，绝不覆盖）；返回值
        永远读账本实际存储的 id。新事实返回 duplicate/conflict 均 False；同身份同指纹
        duplicate=True 且阶段不变；同身份异指纹隔离 conflict=True 且不覆盖。

        - 新事实：事务提交，阶段 ``RECEIVED``，返回 ``duplicate=False, conflict=False``。
        - 同身份同指纹：``duplicate=True``，``trade_id``/``stage`` 不变。
        - 同身份异指纹：事实被隔离，``conflict=True``，不覆盖、不新建。
        """
        if not isinstance(fact, TradeFact):
            raise TypeError(f"fact 必须是 TradeFact: {type(fact)!r}")
        requested_trade_id = _validate_explicit_trade_id(trade_id) if trade_id is not None else None
        fingerprint = _fingerprint_json(fact)
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT trade_id, fingerprint, stage, quarantined, "
                "fees_status, fees_source, fee_evidence_ref "
                "FROM execution_delivery_fact WHERE fact_key=?",
                (fact.fact_key,),
            ).fetchone()
            if row is not None:
                existing_trade_id = str(_row_get(row, "trade_id", 0))
                existing_stage = str(_row_get(row, "stage", 2))
                quarantined = bool(_row_get(row, "quarantined", 3))
                existing_fingerprint = str(_row_get(row, "fingerprint", 1))
                if requested_trade_id is not None and requested_trade_id != existing_trade_id:
                    raise ValueError(
                        "同一 fact_key 已分配 TradeId，禁止改成新 id（不覆盖）: "
                        f"fact_key={fact.fact_key}, 已存={existing_trade_id!r}, "
                        f"传入={requested_trade_id!r}"
                    )
                if existing_fingerprint == fingerprint:
                    return FactRecord(
                        fact_key=fact.fact_key,
                        trade_id=existing_trade_id,
                        stage=existing_stage,
                        duplicate=True,
                        conflict=quarantined,
                        fees_status=str(_row_get(row, "fees_status", 4)),
                        fees_source=str(_row_get(row, "fees_source", 5)),
                        fee_evidence_ref=str(_row_get(row, "fee_evidence_ref", 6)),
                    )
                reason = (
                    f"fingerprint_conflict:{hashlib.sha256(fingerprint.encode()).hexdigest()[:16]}"
                )
                conn.execute(
                    "UPDATE execution_delivery_fact SET quarantined=1, quarantine_reason=?, "
                    "updated_at_ns=? WHERE fact_key=?",
                    (reason, now_ns, fact.fact_key),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO execution_delivery_conflict("
                    "fact_key, incoming_fingerprint, seen_at_ns) VALUES (?, ?, ?)",
                    (fact.fact_key, fingerprint, now_ns),
                )
                logger.error(
                    "成交事实指纹冲突，已隔离: fact_key=%s stage=%s reason=%s",
                    fact.fact_key,
                    existing_stage,
                    reason,
                )
                return FactRecord(
                    fact_key=fact.fact_key,
                    trade_id=existing_trade_id,
                    stage=existing_stage,
                    duplicate=False,
                    conflict=True,
                    fees_status=str(_row_get(row, "fees_status", 4)),
                    fees_source=str(_row_get(row, "fees_source", 5)),
                    fee_evidence_ref=str(_row_get(row, "fee_evidence_ref", 6)),
                )
            chosen_trade_id = (
                requested_trade_id
                if requested_trade_id is not None
                else trade_id_for(fact.fact_key)
            )
            occupied = conn.execute(
                "SELECT fact_key FROM execution_delivery_fact WHERE trade_id=?",
                (chosen_trade_id,),
            ).fetchone()
            if occupied is not None:
                raise ValueError(
                    "TradeId 已被其他成交事实占用: "
                    f"trade_id={chosen_trade_id!r}, 占用 fact_key="
                    f"{str(_row_get(occupied, 'fact_key', 0))!r}"
                )
            conn.execute(
                "INSERT INTO execution_delivery_fact("
                "fact_key, trade_id, fingerprint, stage, stage_detail, account_id, "
                "broker_order_id, instrument_id, side, quantity, price, traded_time_ns, "
                "synthetic, fees, fees_status, fees_source, fee_evidence_ref, "
                "quarantined, quarantine_reason, payload, "
                "created_at_ns, updated_at_ns) "
                "VALUES (?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, '', ?, ?, ?)",
                (
                    fact.fact_key,
                    chosen_trade_id,
                    fingerprint,
                    "RECEIVED",
                    fact.account_id,
                    fact.broker_order_id,
                    fact.instrument_id,
                    fact.side,
                    fact.quantity,
                    fact.price,
                    fact.traded_time_ns,
                    1 if fact.synthetic else 0,
                    fact.fees,
                    fact.fees_status,
                    fact.fees_source,
                    fact.fee_evidence_ref,
                    _dumps(fact.to_payload()),
                    now_ns,
                    now_ns,
                ),
            )
            return FactRecord(
                fact_key=fact.fact_key,
                trade_id=chosen_trade_id,
                stage="RECEIVED",
                fees_status=fact.fees_status,
                fees_source=fact.fees_source,
                fee_evidence_ref=fact.fee_evidence_ref,
            )

    def mark_stage(self, fact_key: str, stage: str, *, detail: str = "") -> bool:
        """单调前进（允许跳级，如 FACT_DURABLE→NT_ORDER_CONFIRMED 直收）；
        同阶段/回退/未知事实返回 ``False``，幂等。"""
        if stage not in _STAGE_INDEX:
            raise ValueError(f"未知阶段: {stage!r}")
        if not isinstance(fact_key, str) or not fact_key:
            raise ValueError(f"fact_key 必须是非空字符串: {fact_key!r}")
        target_index = _STAGE_INDEX[stage]
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT stage, quarantined FROM execution_delivery_fact WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if row is None:
                return False
            if bool(_row_get(row, "quarantined", 1)):
                return False
            current_stage = str(_row_get(row, "stage", 0))
            current_index = self._stage_index(current_stage, fact_key=fact_key)
            if target_index <= current_index:
                return False
            conn.execute(
                "UPDATE execution_delivery_fact SET stage=?, stage_detail=?, updated_at_ns=? "
                "WHERE fact_key=?",
                (stage, detail, now_ns, fact_key),
            )
            return True

    def stage_of(self, fact_key: str) -> str | None:
        row = self._query_one(
            "SELECT stage FROM execution_delivery_fact WHERE fact_key=?",
            (fact_key,),
        )
        if row is None:
            return None
        return str(_row_get(row, "stage", 0))

    def fact(self, fact_key: str) -> FactRecord | None:
        """读取事实摘要；未知事实返回 ``None``，隔离事实 ``conflict=True``。"""
        row = self._query_one(
            "SELECT trade_id, stage, quarantined, fees_status, fees_source, "
            "fee_evidence_ref FROM execution_delivery_fact WHERE fact_key=?",
            (fact_key,),
        )
        if row is None:
            return None
        return FactRecord(
            fact_key=fact_key,
            trade_id=str(_row_get(row, "trade_id", 0)),
            stage=str(_row_get(row, "stage", 1)),
            conflict=bool(_row_get(row, "quarantined", 2)),
            fees_status=str(_row_get(row, "fees_status", 3)),
            fees_source=str(_row_get(row, "fees_source", 4)),
            fee_evidence_ref=str(_row_get(row, "fee_evidence_ref", 5)),
        )

    def trade_fact(self, fact_key: str) -> TradeFact | None:
        """从耐久 payload 重建 :class:`TradeFact`（确认服务/对账消费者使用）。"""
        row = self._query_one(
            "SELECT payload FROM execution_delivery_fact WHERE fact_key=?",
            (fact_key,),
        )
        if row is None:
            return None
        try:
            payload = json.loads(str(_row_get(row, "payload", 0)))
        except (TypeError, ValueError) as exc:
            raise DeliveryDbUnavailable(
                f"状态库事实 payload 不可解析（fact_key={fact_key}）"
            ) from exc
        if not isinstance(payload, dict):
            raise DeliveryDbUnavailable(f"状态库事实 payload 类型非法（fact_key={fact_key}）")
        return TradeFact(**payload)

    def pending_facts(
        self,
        *,
        below: str = "COMPLETE",
        limit: int = 100,
        synthetic: bool | None = None,
    ) -> list[FactRecord]:
        """列出阶段低于 ``below`` 且未隔离的事实（按写入顺序，受 ``limit`` 约束）。"""
        if below not in _STAGE_INDEX:
            raise ValueError(f"未知阶段: {below!r}")
        if limit <= 0:
            return []
        stages = [stage for stage in STAGES if _STAGE_INDEX[stage] < _STAGE_INDEX[below]]
        placeholders = ",".join("?" for _ in stages)
        sql = (
            "SELECT fact_key, trade_id, stage, fees_status, fees_source, fee_evidence_ref "
            "FROM execution_delivery_fact "  # nosec B608
            f"WHERE quarantined=0 AND stage IN ({placeholders})"
        )
        params: list[Any] = list(stages)
        if synthetic is not None:
            sql += " AND synthetic=?"
            params.append(1 if synthetic else 0)
        sql += " ORDER BY created_at_ns, fact_key LIMIT ?"
        params.append(int(limit))
        rows = self._query(sql, tuple(params))
        return [
            FactRecord(
                fact_key=str(_row_get(row, "fact_key", 0)),
                trade_id=str(_row_get(row, "trade_id", 1)),
                stage=str(_row_get(row, "stage", 2)),
                fees_status=str(_row_get(row, "fees_status", 3)),
                fees_source=str(_row_get(row, "fees_source", 4)),
                fee_evidence_ref=str(_row_get(row, "fee_evidence_ref", 5)),
            )
            for row in rows
        ]

    def counts_by_stage(self) -> dict[str, int]:
        """各阶段事实数（含全零阶段键），另给 ``QUARANTINED`` 计数。"""
        counts: dict[str, int] = {stage: 0 for stage in STAGES}
        counts["QUARANTINED"] = 0
        for row in self._query(
            "SELECT stage, COUNT(*) FROM execution_delivery_fact GROUP BY stage"
        ):
            counts[str(_row_get(row, 0, 0))] = int(_row_get(row, 1, 1))
        row = self._query_one("SELECT COUNT(*) FROM execution_delivery_fact WHERE quarantined=1")
        counts["QUARANTINED"] = int(_row_get(row, 0, 0)) if row is not None else 0
        return counts

    def quarantine(self, fact_key: str, reason: str) -> None:
        """显式隔离事实（幂等；未知事实抛 ``ValueError``）。"""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("隔离原因不能为空")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT 1 FROM execution_delivery_fact WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if row is None:
                raise ValueError(f"未知事实，无法隔离: {fact_key}")
            conn.execute(
                "UPDATE execution_delivery_fact SET quarantined=1, quarantine_reason=?, "
                "updated_at_ns=? WHERE fact_key=?",
                (reason.strip(), now_ns, fact_key),
            )

    def is_quarantined(self, fact_key: str) -> bool:
        row = self._query_one(
            "SELECT quarantined FROM execution_delivery_fact WHERE fact_key=?",
            (fact_key,),
        )
        if row is None:
            return False
        return bool(_row_get(row, "quarantined", 0))

    def apply_fee_correction(
        self,
        fact_key: str,
        correction_version: int | None = None,
        delta: str | None = None,
        *,
        status: str | None = None,
        source: str = "",
        evidence_ref: str = "",
    ) -> str:
        if status is not None:
            return self._apply_fee_status(
                fact_key, status=status, source=source, evidence_ref=evidence_ref
            )
        if correction_version is None or delta is None:
            raise ValueError("差额模式必须同时提供 correction_version 与 delta")
        if isinstance(correction_version, bool) or not isinstance(correction_version, int):
            raise ValueError(f"correction_version 必须是整数: {correction_version!r}")
        applied = _canonical_decimal(delta, field="delta")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT fees FROM execution_delivery_fact WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if row is None:
                raise ValueError(f"未知事实，无法施加费用更正: {fact_key}")
            seen = conn.execute(
                "SELECT 1 FROM execution_delivery_fee WHERE fact_key=? AND correction_version=?",
                (fact_key, correction_version),
            ).fetchone()
            if seen is not None:
                return "0"
            current_fee = Decimal(str(_row_get(row, "fees", 0)))
            new_fee = current_fee + Decimal(applied)
            conn.execute(
                "INSERT INTO execution_delivery_fee("
                "fact_key, correction_version, delta, applied_at_ns) VALUES (?, ?, ?, ?)",
                (fact_key, correction_version, applied, now_ns),
            )
            conn.execute(
                "UPDATE execution_delivery_fact SET fees=?, updated_at_ns=? WHERE fact_key=?",
                (format(new_fee.normalize(), "f"), now_ns, fact_key),
            )
            return applied

    def _apply_fee_status(
        self, fact_key: str, *, status: str, source: str, evidence_ref: str
    ) -> str:
        if status not in FEE_STATUSES:
            raise ValueError(f"非法费用状态: {status!r}（允许 {FEE_STATUSES}）")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT fees_status FROM execution_delivery_fact WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if row is None:
                raise ValueError(f"未知事实，无法更新费用状态: {fact_key}")
            if (current := str(_row_get(row, "fees_status", 0))) not in _FEE_STATUS_RANK:
                raise ValueError(f"账本费用状态未知（拒绝 fail-open）: {current!r}")
            if _FEE_STATUS_RANK[status] < _FEE_STATUS_RANK[current]:
                raise ValueError(f"费用状态禁止回退: {current} -> {status}")
            conn.execute(
                "UPDATE execution_delivery_fact SET fees_status=?, "
                "fees_source=CASE WHEN ?='' THEN fees_source ELSE ? END, "
                "fee_evidence_ref=CASE WHEN ?='' THEN fee_evidence_ref ELSE ? END, "
                "updated_at_ns=? WHERE fact_key=?",
                (status, source, source, evidence_ref, evidence_ref, now_ns, fact_key),
            )
        return status

    def fee_status_of(self, fact_key: str) -> str | None:
        row = self._query_one(
            "SELECT fees_status FROM execution_delivery_fact WHERE fact_key=?", (fact_key,)
        )
        if row is None:
            return None
        return str(_row_get(row, "fees_status", 0))

    def fee_of(self, fact_key: str) -> str | None:
        row = self._query_one(
            "SELECT fees FROM execution_delivery_fact WHERE fact_key=?",
            (fact_key,),
        )
        if row is None:
            return None
        return str(_row_get(row, "fees", 0))

    # ── 参与者 receipt（业务写 + receipt 同事务） ──
    def add_participant_receipt(
        self,
        fact_key: str,
        participant: str,
        *,
        payload: str = "",
        write: Callable[[sqlite3.Connection], None] | None = None,
    ) -> bool:
        """原子登记参与者 receipt；重复登记返回 ``False`` 且不重复执行 ``write``。"""
        if not isinstance(participant, str) or not participant.strip():
            raise ValueError(f"participant 必须是非空字符串: {participant!r}")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT 1 FROM execution_delivery_participant WHERE fact_key=? AND participant=?",
                (fact_key, participant),
            ).fetchone()
            if existing is not None:
                return False
            if not isinstance(payload, str):
                raise ValueError(f"payload 必须是字符串: {payload!r}")
            if write is not None:
                write(conn)
            conn.execute(
                "INSERT INTO execution_delivery_participant("
                "fact_key, participant, payload, created_at_ns) VALUES (?, ?, ?, ?)",
                (fact_key, participant, payload, now_ns),
            )
            return True

    def participant_receipts(self, fact_key: str) -> dict[str, str]:
        """该事实已完成的参与者 receipt（name → payload）。"""
        rows = self._query(
            "SELECT participant, payload FROM execution_delivery_participant "
            "WHERE fact_key=? ORDER BY participant",
            (fact_key,),
        )
        return {
            str(_row_get(row, "participant", 0)): str(_row_get(row, "payload", 1)) for row in rows
        }

    # ── 预占账 ──
    def open_reservation(
        self,
        reservation_id: str,
        *,
        account_id: str,
        instrument_id: str,
        order_id: str,
        lineage_id: str,
        quantity: int,
        funds: str,
    ) -> None:
        """建立预占；同参重放幂等，参数不同则 ``ValueError``。"""
        if not isinstance(reservation_id, str) or not reservation_id.strip():
            raise ValueError(f"reservation_id 必须是非空字符串: {reservation_id!r}")
        for name, value in (
            ("account_id", account_id),
            ("instrument_id", instrument_id),
            ("order_id", order_id),
            ("lineage_id", lineage_id),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 必须是非空字符串: {value!r}")
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise ValueError(f"quantity 必须为正整数: {quantity!r}")
        canonical_funds = _canonical_decimal(funds, field="funds")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT account_id, instrument_id, order_id, lineage_id, quantity, funds "
                "FROM execution_delivery_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if row is not None:
                same = (
                    str(_row_get(row, "account_id", 0)) == account_id
                    and str(_row_get(row, "instrument_id", 1)) == instrument_id
                    and str(_row_get(row, "order_id", 2)) == order_id
                    and str(_row_get(row, "lineage_id", 3)) == lineage_id
                    and int(_row_get(row, "quantity", 4)) == quantity
                    and str(_row_get(row, "funds", 5)) == canonical_funds
                )
                if same:
                    return
                raise ValueError(f"预占已存在且参数不一致: reservation_id={reservation_id}")
            conn.execute(
                "INSERT INTO execution_delivery_reservation("
                "reservation_id, account_id, instrument_id, order_id, lineage_id, "
                "quantity, funds, consumed_quantity, version, released, release_reason, "
                "created_at_ns, updated_at_ns) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, '', ?, ?)",
                (
                    reservation_id,
                    account_id,
                    instrument_id,
                    order_id,
                    lineage_id,
                    quantity,
                    canonical_funds,
                    now_ns,
                    now_ns,
                ),
            )

    def consume_reservation(self, reservation_id: str, *, fact_key: str, quantity: int) -> int:
        """每 fact 全局只消耗一次；返回实际消耗量（不超过剩余量）。"""
        if not isinstance(fact_key, str) or not fact_key:
            raise ValueError(f"fact_key 必须是非空字符串: {fact_key!r}")
        if isinstance(quantity, bool) or not isinstance(quantity, int):
            raise ValueError(f"quantity 必须是整数: {quantity!r}")
        if quantity <= 0:
            return 0
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT quantity, consumed_quantity, released "
                "FROM execution_delivery_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if row is None:
                return 0
            if bool(_row_get(row, "released", 2)):
                return 0
            already = conn.execute(
                "SELECT 1 FROM execution_delivery_reservation_fact WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if already is not None:
                return 0
            total = int(_row_get(row, "quantity", 0))
            consumed = int(_row_get(row, "consumed_quantity", 1))
            remaining = total - consumed
            if remaining <= 0:
                return 0
            applied = min(quantity, remaining)
            conn.execute(
                "INSERT INTO execution_delivery_reservation_fact("
                "fact_key, reservation_id, quantity, consumed_at_ns) VALUES (?, ?, ?, ?)",
                (fact_key, reservation_id, applied, now_ns),
            )
            conn.execute(
                "UPDATE execution_delivery_reservation SET consumed_quantity=?, "
                "version=version+1, updated_at_ns=? WHERE reservation_id=?",
                (consumed + applied, now_ns, reservation_id),
            )
            return applied

    def release_reservation(self, reservation_id: str, *, reason: str) -> None:
        """释放预占余量（幂等；重复释放保留首次原因）。"""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("释放原因不能为空")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT released FROM execution_delivery_reservation WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"未知预占: {reservation_id}")
            if bool(_row_get(row, "released", 0)):
                return
            conn.execute(
                "UPDATE execution_delivery_reservation SET released=1, release_reason=?, "
                "version=version+1, updated_at_ns=? WHERE reservation_id=?",
                (reason.strip(), now_ns, reservation_id),
            )

    def reservation_state(self, reservation_id: str) -> dict[str, Any] | None:
        """预占快照（未释放/已消耗/剩余/版本）；未知返回 ``None``。"""
        row = self._query_one(
            "SELECT reservation_id, account_id, instrument_id, order_id, lineage_id, "
            "quantity, funds, consumed_quantity, version, released, release_reason "
            "FROM execution_delivery_reservation WHERE reservation_id=?",
            (reservation_id,),
        )
        if row is None:
            return None
        total = int(_row_get(row, "quantity", 5))
        consumed = int(_row_get(row, "consumed_quantity", 7))
        return {
            "reservation_id": str(_row_get(row, "reservation_id", 0)),
            "account_id": str(_row_get(row, "account_id", 1)),
            "instrument_id": str(_row_get(row, "instrument_id", 2)),
            "order_id": str(_row_get(row, "order_id", 3)),
            "lineage_id": str(_row_get(row, "lineage_id", 4)),
            "quantity": total,
            "funds": str(_row_get(row, "funds", 6)),
            "consumed_quantity": consumed,
            "remaining_quantity": total - consumed,
            "version": int(_row_get(row, "version", 8)),
            "released": bool(_row_get(row, "released", 9)),
            "release_reason": str(_row_get(row, "release_reason", 10)),
        }

    def fact_reserves_settled(self, fact_key: str) -> bool:
        """该事实绑定的预占是否都已释放（无绑定视为已结清）。"""
        rows = self._query(
            "SELECT r.released FROM execution_delivery_reservation_fact AS rf "
            "JOIN execution_delivery_reservation AS r "
            "ON r.reservation_id = rf.reservation_id WHERE rf.fact_key=?",
            (fact_key,),
        )
        return all(bool(_row_get(row, "released", 0)) for row in rows)

    # ── 基线与覆盖集合 ──
    def record_baseline(
        self,
        baseline_id: str,
        *,
        account_id: str,
        instrument_id: str,
        trading_day: str,
        source: str,
        query_start_ns: int,
        query_end_ns: int,
        fact_keys: Sequence[str],
        complete: bool,
    ) -> None:
        """记录一次持仓/成本基线与该基线查询到的成交集合（同参重放幂等）。"""
        if not isinstance(baseline_id, str) or not baseline_id.strip():
            raise ValueError(f"baseline_id 必须是非空字符串: {baseline_id!r}")
        if not isinstance(trading_day, str) or len(trading_day) != 8 or not trading_day.isdigit():
            raise ValueError(f"trading_day 必须是 YYYYMMDD: {trading_day!r}")
        if not isinstance(source, str) or not source.strip():
            raise ValueError("基线来源不能为空")
        if isinstance(query_start_ns, bool) or not isinstance(query_start_ns, int):
            raise ValueError(f"query_start_ns 必须是整数: {query_start_ns!r}")
        if isinstance(query_end_ns, bool) or not isinstance(query_end_ns, int):
            raise ValueError(f"query_end_ns 必须是整数: {query_end_ns!r}")
        if query_end_ns < query_start_ns:
            raise ValueError("基线查询区间非法: query_end_ns < query_start_ns")
        normalized_keys = sorted({str(key) for key in fact_keys})
        keys_json = _dumps(normalized_keys)
        complete_flag = 1 if complete else 0
        now_ns = self._now_ns()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT account_id, instrument_id, trading_day, source, query_start_ns, "
                "query_end_ns, fact_keys, complete FROM execution_delivery_baseline "
                "WHERE baseline_id=?",
                (baseline_id,),
            ).fetchone()
            if row is not None:
                same = (
                    str(_row_get(row, "account_id", 0)) == account_id
                    and str(_row_get(row, "instrument_id", 1)) == instrument_id
                    and str(_row_get(row, "trading_day", 2)) == trading_day
                    and str(_row_get(row, "source", 3)) == source
                    and int(_row_get(row, "query_start_ns", 4)) == query_start_ns
                    and int(_row_get(row, "query_end_ns", 5)) == query_end_ns
                    and str(_row_get(row, "fact_keys", 6)) == keys_json
                    and int(_row_get(row, "complete", 7)) == complete_flag
                )
                if same:
                    return
                raise ValueError(f"基线已存在且内容不一致: baseline_id={baseline_id}")
            conn.execute(
                "INSERT INTO execution_delivery_baseline("
                "baseline_id, account_id, instrument_id, trading_day, source, "
                "query_start_ns, query_end_ns, fact_keys, complete, created_at_ns) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    baseline_id,
                    account_id,
                    instrument_id,
                    trading_day,
                    source,
                    query_start_ns,
                    query_end_ns,
                    keys_json,
                    complete_flag,
                    now_ns,
                ),
            )

    def mark_covered(self, fact_key: str, *, baseline_id: str) -> None:
        """标记某事实已被基线覆盖（幂等；未知基线 ``ValueError``）。"""
        if not isinstance(fact_key, str) or not fact_key:
            raise ValueError(f"fact_key 必须是非空字符串: {fact_key!r}")
        now_ns = self._now_ns()
        with self._transaction() as conn:
            baseline = conn.execute(
                "SELECT 1 FROM execution_delivery_baseline WHERE baseline_id=?",
                (baseline_id,),
            ).fetchone()
            if baseline is None:
                raise ValueError(f"未知基线，无法标记覆盖: {baseline_id}")
            existing = conn.execute(
                "SELECT baseline_id FROM execution_delivery_coverage WHERE fact_key=?",
                (fact_key,),
            ).fetchone()
            if existing is not None:
                return
            conn.execute(
                "INSERT INTO execution_delivery_coverage("
                "fact_key, baseline_id, covered_at_ns) VALUES (?, ?, ?)",
                (fact_key, baseline_id, now_ns),
            )

    def coverage_for(self, account_id: str, instrument_id: str, trading_day: str) -> dict[str, Any]:
        """账户/证券/交易日的基线覆盖快照。

        ``complete`` 只有在「全部基线都标记 complete」且「基线内每笔事实都已
        标记覆盖」时才为 ``True``；cache miss 不得当成「未入账」的证据。
        """
        rows = self._query(
            "SELECT baseline_id, fact_keys, complete FROM execution_delivery_baseline "
            "WHERE account_id=? AND instrument_id=? AND trading_day=? "
            "ORDER BY created_at_ns, baseline_id",
            (account_id, instrument_id, trading_day),
        )
        baseline_ids: list[str] = []
        baseline_fact_keys: set[str] = set()
        snapshot_complete = bool(rows)
        for row in rows:
            baseline_ids.append(str(_row_get(row, "baseline_id", 0)))
            try:
                keys = json.loads(str(_row_get(row, "fact_keys", 1)))
            except (TypeError, ValueError) as exc:
                raise DeliveryDbUnavailable(
                    f"状态库基线 fact_keys 不可解析（baseline_id={baseline_ids[-1]}）"
                ) from exc
            if not isinstance(keys, list):
                raise DeliveryDbUnavailable(
                    f"状态库基线 fact_keys 类型非法（baseline_id={baseline_ids[-1]}）"
                )
            baseline_fact_keys.update(str(key) for key in keys)
            snapshot_complete = snapshot_complete and bool(_row_get(row, "complete", 2))
        covered_fact_keys: set[str] = set()
        if baseline_fact_keys:
            placeholders = ",".join("?" for _ in baseline_fact_keys)
            covered_rows = self._query(
                "SELECT fact_key FROM execution_delivery_coverage "  # nosec B608
                f"WHERE fact_key IN ({placeholders})",
                tuple(sorted(baseline_fact_keys)),
            )
            covered_fact_keys = {str(_row_get(row, "fact_key", 0)) for row in covered_rows}
        return {
            "account_id": account_id,
            "instrument_id": instrument_id,
            "trading_day": trading_day,
            "baseline_ids": baseline_ids,
            "baseline_count": len(baseline_ids),
            "baseline_fact_keys": sorted(baseline_fact_keys),
            "covered_fact_keys": sorted(covered_fact_keys & baseline_fact_keys),
            "snapshot_complete": snapshot_complete,
            "complete": snapshot_complete and baseline_fact_keys <= covered_fact_keys,
        }

    # ── 供 G4 撤单重挂使用的置信查询 ──
    def confirmed_fill_quantity(self, *, account_id: str, order_id: str) -> int:
        """stage >= PARTICIPANTS_CONFIRMED 且未隔离的逐笔成交数量之和。"""
        threshold = _STAGE_INDEX["PARTICIPANTS_CONFIRMED"]
        stages = [stage for stage in STAGES if _STAGE_INDEX[stage] >= threshold]
        placeholders = ",".join("?" for _ in stages)
        row = self._query_one(
            "SELECT COALESCE(SUM(quantity), 0) FROM execution_delivery_fact "  # nosec B608
            f"WHERE account_id=? AND broker_order_id=? AND quarantined=0 "
            f"AND stage IN ({placeholders})",
            (account_id, order_id, *stages),
        )
        return int(_row_get(row, 0, 0)) if row is not None else 0

    def pending_fill_quantity(self, *, account_id: str, order_id: str) -> int:
        """stage < PARTICIPANTS_CONFIRMED 且未隔离的逐笔成交数量之和。"""
        threshold = _STAGE_INDEX["PARTICIPANTS_CONFIRMED"]
        stages = [stage for stage in STAGES if _STAGE_INDEX[stage] < threshold]
        placeholders = ",".join("?" for _ in stages)
        row = self._query_one(
            "SELECT COALESCE(SUM(quantity), 0) FROM execution_delivery_fact "  # nosec B608
            f"WHERE account_id=? AND broker_order_id=? AND quarantined=0 "
            f"AND stage IN ({placeholders})",
            (account_id, order_id, *stages),
        )
        return int(_row_get(row, 0, 0)) if row is not None else 0

    def has_pending_facts(self, *, account_id: str, order_id: str) -> bool:
        """该账户/柜台订单是否仍有未 COMPLETE 或已隔离的事实（fail-closed）。"""
        row = self._query_one(
            "SELECT 1 FROM execution_delivery_fact WHERE account_id=? "
            "AND broker_order_id=? AND (quarantined=1 OR stage <> 'COMPLETE') LIMIT 1",
            (account_id, order_id),
        )
        return row is not None


__all__ = [
    "DELIVERY_SCHEMA_VERSION",
    "STAGES",
    "DeliveryDbUnavailable",
    "ExecutionDeliveryRepo",
    "FactRecord",
    "TradeFact",
    "trade_id_for",
]
