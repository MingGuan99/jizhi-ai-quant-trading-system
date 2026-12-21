"""孤立包装请求：wrapper 在认领前崩溃后，同次 Windows 请求的候选列举与事务内解除。

正常情况下迟到 wrapper 会经 ``acknowledge_missed_wrapper`` 放掉错过槽的请求；若同次
wrapper 已在认领前崩溃（2026-11-24 温度计入口 ``database is locked`` 退出 3），就再也
没有 wrapper 来确认，本任务名被 ``pending_windows_requests`` 永久挡住。本模块只列候选
并在同一事务内重核后解除；是否解除由派发器凭 Windows 已消费证据决定。
"""

from __future__ import annotations

import json
import logging
import sqlite3
from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from typing import Any, Literal, Mapping

from my_trader_pkg.common.project_schedule_rpc import (
    NativeWindowsRequest,
    _identity,
    acknowledge_request,
    settle_native_request,
)
from my_trader_pkg.common.unknown import is_unknown

_LOG = logging.getLogger(__name__)

_ORPHAN_WRAPPER_SQL = (
    "SELECT rpc.task, rpc.slot, rpc.registration_id, rpc.invocation_id, slots.detail "
    "FROM schedule_windows_requests rpc "
    "JOIN schedule_slots slots ON slots.task=rpc.task AND slots.slot=rpc.slot "
    "WHERE rpc.kind='wrapped' AND rpc.native_result IS NULL AND rpc.wrapper_claimed=0 "
    "AND slots.status='missed' ORDER BY rpc.task, rpc.slot"
)


def orphaned_wrapper_requests(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """已被判为错过且未启动、却仍未认领的包装请求（迟到 wrapper 的执行权已关掉）。"""
    result: list[dict[str, Any]] = []
    for task, slot, registration_id, invocation_id, detail in conn.execute(_ORPHAN_WRAPPER_SQL):
        try:
            record = json.loads(detail)
        except ValueError:
            _LOG.debug("错过槽 detail 不可解析，不列为孤立候选: %s@%s", task, slot)
            continue
        if (
            isinstance(record, dict)
            and record.get("not_started") is True
            and not record.get("started_at")
            and isinstance(record.get("claimed_at"), str)
            and _identity(record) == (task, slot, registration_id, invocation_id)
        ):
            result.append(record)
    return result


def release_orphaned_wrapper_request(conn: sqlite3.Connection, record: Mapping[str, Any]) -> bool:
    """同一事务内重核候选未变后，补记接受与认领位以解除占用；返回是否已解除。"""
    identity = _identity(record)
    if is_unknown(identity) or record not in orphaned_wrapper_requests(conn):
        return False
    acknowledge_request(conn, record, accepted=True, claimed=True)
    return (
        conn.execute(
            "SELECT 1 FROM schedule_windows_requests WHERE kind='wrapped' "
            "AND task=? AND slot=? AND registration_id=? AND invocation_id=?",
            identity,
        ).fetchone()
        is None
    )


def release_rejected_wrapper_request(conn: sqlite3.Connection, record: Mapping[str, Any]) -> bool:
    """任务已禁用且认领后从未启动：请求不会再被消费，撤销占用而不伪造接受/认领位。"""
    identity = _identity(record)
    if is_unknown(identity) or record not in orphaned_wrapper_requests(conn):
        return False
    return (
        conn.execute(
            "DELETE FROM schedule_windows_requests WHERE kind='wrapped' AND native_result IS NULL "
            "AND task=? AND slot=? AND registration_id=? AND invocation_id=?",
            identity,
        ).rowcount
        == 1
    )


_STALE_NATIVE_SQL = (
    "SELECT rpc.task, rpc.slot, rpc.registration_id, rpc.invocation_id, rpc.physical_task_name, "
    "slots.detail FROM schedule_windows_requests rpc "
    "JOIN schedule_slots slots ON slots.task=rpc.task AND slots.slot=rpc.slot "
    "WHERE rpc.kind='native' AND rpc.native_result IS NULL ORDER BY rpc.task, rpc.slot"
)


def stale_native_requests(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """结果未知的原生请求，附原认领时刻。

    ``schtasks /run`` 对已禁用任务返回 rc=1，提交路径把它记成 unknown 且此后再无结清
    路径（2026-11-25 生产：7 条此类请求让 1.0.58 升级重注册整体被拒）。
    """
    result: list[dict[str, Any]] = []
    for task, slot, registration_id, invocation_id, physical, detail in conn.execute(
        _STALE_NATIVE_SQL
    ):
        try:
            record = json.loads(detail)
        except ValueError:
            _LOG.debug("原生请求槽 detail 不可解析，不列为待结清: %s@%s", task, slot)
            continue
        if (
            isinstance(record, dict)
            and isinstance(record.get("claimed_at"), str)
            and isinstance(physical, str)
            and _identity(record) == (task, slot, registration_id, invocation_id)
        ):
            result.append(
                {
                    "task_id": task,
                    "slot": slot,
                    "registration_id": registration_id,
                    "invocation_id": invocation_id,
                    "physical_task_name": physical,
                    "claimed_at": record["claimed_at"],
                }
            )
    return result


def settle_stale_native_request(
    conn: sqlite3.Connection,
    item: Mapping[str, Any],
    outcome: Literal["accepted", "rejected"],
    error: str,
) -> bool:
    """同一事务内重核仍未结清后，按既有原生结清语义推进请求与槽位。"""
    if item not in stale_native_requests(conn):
        return False
    request = NativeWindowsRequest(
        item["task_id"],
        item["physical_task_name"],
        item["registration_id"],
        item["invocation_id"],
        item["slot"],
    )
    return settle_native_request(conn, request, outcome, error)


class OrphanRequestLedger(ABC):
    """槽账本的孤立请求读写面；由 ``SlotLedger`` 混入，共用其短事务连接。"""

    @abstractmethod
    def _connect(self) -> AbstractContextManager[sqlite3.Connection]: ...

    def orphaned_wrapper_requests(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return orphaned_wrapper_requests(conn)

    def release_orphaned_wrapper_request(self, record: Mapping[str, Any]) -> bool:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return release_orphaned_wrapper_request(conn, record)

    def release_rejected_wrapper_request(self, record: Mapping[str, Any]) -> bool:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return release_rejected_wrapper_request(conn, record)

    def stale_native_requests(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return stale_native_requests(conn)

    def settle_stale_native_request(
        self, item: Mapping[str, Any], outcome: Literal["accepted", "rejected"], error: str
    ) -> bool:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return settle_stale_native_request(conn, item, outcome, error)
