"""G4 撤单重挂协调器的 CAS 更新原语（从 cancel_replace 拆出，控制单文件行数）。"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence

from .cancel_replace_schema import _ATTEMPT_TRANSITIONS, _P
from .cancel_replace_support import _now_ms


class _CasMixin:
    """CAS 更新原语（operation / attempt），供主协调器复用。"""

    # 由姐妹 mixin _StorageMixin.__init__ 注入（重启恢复时推进）；此处仅做类型声明，
    # 不产生任何运行时属性，避免 mixin 之间的循环耦合。
    _session_generation: int

    def _op_cas(
        self,
        conn: sqlite3.Connection,
        operation_id: str,
        *,
        from_states: frozenset[str],
        to_state: str,
        extra_set: str = "",
        extra_params: Sequence[object] = (),
        generation: int | None = None,
        expected_version: int | None = None,
    ) -> bool:
        placeholders = ", ".join("?" for _ in from_states)
        sets = ["state = ?", "version = version + 1", "updated_ms = ?"]
        params: list[object] = [to_state, _now_ms()]
        if extra_set:
            sets.append(extra_set)
            params.extend(extra_params)
        sql = (
            f"UPDATE {_P}operation SET {', '.join(sets)} "  # nosec B608
            f"WHERE operation_id = ? AND state IN ({placeholders})"
        )
        params.append(operation_id)
        params.extend(sorted(from_states))
        if expected_version is not None:
            sql += " AND version = ?"
            params.append(expected_version)
        if generation is not None:
            sql += " AND generation = ?"
            params.append(generation)
        # 旧 generation/session 的写入被拒绝（重启恢复推进 generation 后旧会话 CAS 不命中）。
        sql += " AND generation <= ?"
        params.append(self._session_generation)
        return conn.execute(sql, params).rowcount == 1

    def _attempt_cas(
        self,
        conn: sqlite3.Connection,
        attempt_id: str,
        *,
        from_states: frozenset[str],
        to_state: str,
        extra_set: str = "",
        extra_params: Sequence[object] = (),
        detail: str | None = None,
    ) -> bool:
        if not any(
            to_state in _ATTEMPT_TRANSITIONS.get(state, frozenset()) for state in from_states
        ):
            return False
        placeholders = ", ".join("?" for _ in from_states)
        sets = ["state = ?", "version = version + 1", "updated_ms = ?"]
        params: list[object] = [to_state, _now_ms()]
        if detail is not None:
            sets.append("detail = ?")
            params.append(detail)
        if extra_set:
            sets.append(extra_set)
            params.extend(extra_params)
        sql = (
            f"UPDATE {_P}attempt SET {', '.join(sets)} "  # nosec B608
            f"WHERE attempt_id = ? AND state IN ({placeholders})"
        )
        params.append(attempt_id)
        params.extend(sorted(from_states))
        sql += " AND generation <= ?"
        params.append(self._session_generation)
        return conn.execute(sql, params).rowcount == 1
