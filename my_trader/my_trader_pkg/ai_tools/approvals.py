"""AI 工具审批工作流 (Phase 1 S1.6, 2026-05-15; Phase 2 SQLite 跨进程, 2026-06-14).

将 ``require_confirmation=True`` 工具的"AI 调用 → 真实执行"切成两段:

1. AI 调用 → ``ApprovalQueue.submit`` 入队, 立即返回 ``pending_approval_id``
2. 人审 → ``ApprovalQueue.approve(id, approver)``  →  ``ApprovalGate.execute_approved``
   真实调用 ``ToolRegistry.invoke``

红线对应 (架构 §3.3 铁律)
=========================
- **铁律 1 风控不可绕过**: ``execute_approved`` 走的是同一 ``ToolRegistry.invoke``,
  与人工直接调用走同一 ``PreTradeRiskPipeline``.
- **铁律 3 破坏性工具必审批**: 任何 ``require_confirmation=True`` 工具默认拒绝
  AI 直接调用; 必须经 ApprovalQueue.
- **R2 进程隔离**: 队列与执行都在 HFT Engine 进程内; AI Service 通过 IPC 投递
  入队请求和拉取结果.

存储 (Phase 2: SQLite 跨进程共享, 2026-06-14)
=============================================
四进程拓扑下, AI 写工具在 **HFT Engine 进程**入队 pending(经 ``AIIPCServer`` →
``ApprovalGate.invoke_with_approval``), 而审批 UI 在 **web_monitor 进程**.
旧实现 ``get_approval_queue()`` 是**进程级内存单例** —— web_monitor 进程的单例
看不到 HFT 进程入队的 pending → 审批闭环断裂(PR #663 遗留).

现 ``ApprovalQueue`` 支持两种后端:

- **内存** (``_MemoryApprovalStore``, 默认): 进程内 dict, 与历史行为逐字一致.
  直接 ``ApprovalQueue()`` 构造时用 —— 单测 / 临时用途, 进程重启即丢.
- **SQLite** (``_SqliteApprovalStore``): 落 ``persistence.py`` 的 ``ai_approvals``
  表(``hx_state.db``), HFT(提交 pending)与 web_monitor(审批/拒绝)经同一文件
  共享队列状态. WAL + ``busy_timeout`` 扛多进程并发读写, ``BEGIN IMMEDIATE`` CAS
  保审批状态机迁移原子且幂等(approve/reject 仅在 ``pending`` 时生效).
  生产单例 ``get_approval_queue()`` 默认走此后端.

进程重启不再丢 pending(SQLite 持久化); 审计仍双写 ``commands.log`` / ``ai_decision.jsonl``.

注: 监听器(``register_listener`` / ``_notify``)是**进程内**回调 —— SQLite 后端下
跨进程的状态变更不会触发对端进程的监听器(无跨进程 pub/sub); 审批 UI 走 REST 轮询
``/api/ai/approvals`` 拿最新状态, 不依赖监听器.

预授权 (架构 §3.3 第 4 条)
==========================
见 ``ai_tools.batch_pre_auth``: ``MT_BATCH_PRE_AUTH=1`` 时命中规则可跳过人工审批,
仍走 ``ToolRegistry.invoke`` / PreTradeRiskPipeline (不可绕过风控铁律).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from my_trader_pkg.ai_tools.audit import record_event

logger = logging.getLogger("hx.ai_tools.approvals")

ApprovalStatus = Literal[
    "pending",
    "approved",
    "execution_pending",
    "executing",
    "rejected",
    "executed",
    "failed",
    "expired",
]
"""审批生命周期状态.

- ``pending``: AI 已请求, 等待人审
- ``approved``: 已人审批准, 未执行 (短暂状态; ``ApprovalGate.execute_approved``
  会在批准回调内立即调用真实工具, 完成后状态变 ``executed`` 或 ``failed``)
- ``execution_pending``: 人审已过, 但 HFT IPC 执行通道失败 / 孤儿 executing 回收;
  可经 ``POST .../execute`` 重试, 不得伪装成「已执行」
- ``executing``: 已被某个执行者**原子领取**、真实工具调用进行中 (防双执行的中间态;
  2026-07-12). ``execute_approved`` 用 ``approved|execution_pending → executing``
  的 CAS 抢占, 只有赢家能调 ``ToolRegistry.invoke``
- ``rejected``: 已人审拒绝, 不执行
- ``executed``: 真实工具调用成功 (``result`` 字段含返回)
- ``failed``: 真实工具调用失败 (``result.error`` 字段含原因)
- ``expired``: 超时未处理, 自动失效 (TTL 配置在 ApprovalQueue)
"""


@dataclass(slots=True)
class ApprovalRequest:
    """单条审批请求."""

    id: str
    tool_name: str
    args: dict[str, Any]
    requester: str  # caller_role (trader / pm / admin / "ai")
    source: str  # InvocationSource (human / strategy / ai)
    reason: str | None
    created_at_ns: int
    expires_at_ns: int | None
    status: ApprovalStatus = "pending"
    decided_by: str | None = None
    decided_at_ns: int | None = None
    decision_note: str | None = None
    result: dict[str, Any] | None = None
    # FA-001 (2026-08-16): 领取执行时间戳, claim_for_execution 与 CAS 同事务写入.
    # reclaim_stale_executing 以此为锚判孤儿; 批准滞留场景下不得误用 decided_at_ns.
    claimed_at_ns: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ──────────────────────────────────────────────────────────────────
# 存储后端 (内存 / SQLite)
# ──────────────────────────────────────────────────────────────────
#
# ApprovalQueue 把"记录怎么存"委托给 store, 自身只管 TTL 计算 / 状态机编排 /
# 监听器通知. 两个 store 暴露同一组原语:
#   insert / get / all / decide(CAS) / set_result / sweep_expired / evict
# ``decide`` 是审批状态机的 compare-and-set 核心: 仅当当前状态 == expect 时迁移,
# 返回 (记录, 是否真的迁移). 这把"幂等 + 并发安全"下沉到 store —— 内存版靠 RLock,
# SQLite 版靠 ``BEGIN IMMEDIATE`` 事务(跨进程串行化写者).


class _MemoryApprovalStore:
    """进程内 dict 存储 —— 与历史 ``ApprovalQueue._records`` 行为逐字一致."""

    def __init__(self) -> None:
        self._records: dict[str, ApprovalRequest] = {}
        self._lock = threading.RLock()

    def insert(self, rec: ApprovalRequest) -> None:
        with self._lock:
            self._records[rec.id] = rec

    def get(self, approval_id: str) -> ApprovalRequest | None:
        with self._lock:
            return self._records.get(approval_id)

    def all(self) -> list[ApprovalRequest]:
        with self._lock:
            return list(self._records.values())

    def count_by_status(self) -> dict[str, int]:
        """按状态全量计数 (不截断) — stats 角标/待重试提示口径 (R-011)."""
        with self._lock:
            counts: dict[str, int] = {}
            for rec in self._records.values():
                counts[rec.status] = counts.get(rec.status, 0) + 1
            return counts

    def decide(
        self,
        approval_id: str,
        *,
        expect: ApprovalStatus,
        new_status: ApprovalStatus,
        decided_by: str = "",
        decided_at_ns: int = 0,
        decision_note: str | None = None,
        update_decision: bool = True,
        claimed_at_ns: int | None = None,
    ) -> tuple[ApprovalRequest | None, bool]:
        with self._lock:
            rec = self._records.get(approval_id)
            if rec is None:
                return None, False
            if rec.status != expect:
                return rec, False
            rec.status = new_status
            # update_decision=False: 仅迁移状态, **保留**原 decided_by/decided_at_ns/
            # decision_note (approved→executing 抢占不得覆盖人审批准人身份, 否则抹掉
            # "谁批准了这笔真实下单"的合规审计 — Fable5 审计 #1911 P1 blocker).
            if update_decision:
                rec.decided_by = decided_by
                rec.decided_at_ns = decided_at_ns
                rec.decision_note = decision_note
            elif claimed_at_ns is not None:
                # FA-001: 领取时间与 CAS 同锁原子写入, reclaim 以此为锚.
                rec.claimed_at_ns = int(claimed_at_ns)
            return rec, True

    def set_result(
        self, approval_id: str, result: dict[str, Any], success: bool
    ) -> ApprovalRequest | None:
        with self._lock:
            rec = self._records.get(approval_id)
            if rec is None:
                return None
            rec.result = dict(result)
            rec.status = "executed" if success else "failed"
            return rec

    def attach_result(self, approval_id: str, result: dict[str, Any]) -> ApprovalRequest | None:
        """只写 result, 不改 status (供 execution_pending 通道失败留痕)."""
        with self._lock:
            rec = self._records.get(approval_id)
            if rec is None:
                return None
            rec.result = dict(result)
            return rec

    def sweep_expired(self, now_ns: int) -> None:
        with self._lock:
            for rec in self._records.values():
                if (
                    rec.status in ("pending", "approved")
                    and rec.expires_at_ns is not None
                    and now_ns > rec.expires_at_ns
                ):
                    # RULING-2 (2026-09-28 用户裁决实施): TTL 覆盖请求全生命周期
                    # (提交→批准→执行启动) —— 已批准记录过期同样失效, 防止旧决策
                    # 在新市场下任意时刻执行。无期限提交 (expires_at_ns=None)
                    # 与补偿态 execution_pending 不参与过期 (后者过期会堵死重试)。
                    rec.status = "expired"
                    rec.decided_at_ns = now_ns

    def evict(self, max_size: int) -> None:
        with self._lock:
            if len(self._records) < max_size:
                return
            removable = sorted(
                (r for r in self._records.values() if r.status != "pending"),
                key=lambda r: r.created_at_ns,
            )
            drop_count = max(1, len(self._records) - max_size + 1)
            for r in removable[:drop_count]:
                self._records.pop(r.id, None)


def _json_loads(text: Any, default: Any) -> Any:
    if text is None:
        return default
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("ai_approvals JSON 解析失败, 用默认值: %s", e)
        return default


class _SqliteApprovalStore:
    """SQLite 存储 —— 落 ``persistence.ai_approvals`` 表, 跨进程共享队列状态.

    连接策略:
    - ``db_path=None`` (默认): 走全局 ``persistence.get_pool()``(跟随 ``MT_STATE_DB``,
      生产里 HFT / web_monitor 各进程一个池). 这是生产单例用的路径.
    - ``db_path=<file>``: 独立连接池(``persistence.make_connection_pool``), 用于在
      同一进程内构造多个指向同一文件的队列以模拟"两进程经 SQLite 互见"(测试 / smoke).

    并发与幂等:
    - WAL + ``busy_timeout``(连接池统一 PRAGMA): 多进程读写不会立即 "database is
      locked", 而是等待至超时.
    - ``decide`` 用 ``BEGIN IMMEDIATE`` 取 RESERVED 锁后 SELECT→比对→UPDATE→COMMIT,
      跨进程只有一个写者能把 ``pending`` 迁走 → approve/reject 天然幂等、无双重迁移.
    - 读(``get`` / ``all`` / ``count``)在 autocommit 下每次都是新读事务, WAL 保证
      看得到对端进程已 COMMIT 的最新写.
    """

    _COLUMNS = (
        "id, tool_name, args, requester, source, reason, created_at_ns, "
        "expires_at_ns, status, decided_by, decided_at_ns, decision_note, result, "
        "claimed_at_ns"
    )

    def __init__(self, *, db_path: str | Path | None = None) -> None:
        self._explicit_pool: Any = None
        if db_path is not None:
            import my_trader_pkg.engine.persistence as persistence

            self._explicit_pool = persistence.make_connection_pool(Path(db_path))

    def _conn(self) -> Any:
        if self._explicit_pool is not None:
            return self._explicit_pool.get()
        import my_trader_pkg.engine.persistence as persistence

        return persistence.get_pool().get()

    @staticmethod
    def _row_to_req(row: Any) -> ApprovalRequest:
        return ApprovalRequest(
            id=row["id"],
            tool_name=row["tool_name"],
            args=_json_loads(row["args"], {}),
            requester=row["requester"],
            source=row["source"],
            reason=row["reason"],
            created_at_ns=int(row["created_at_ns"]),
            expires_at_ns=(int(row["expires_at_ns"]) if row["expires_at_ns"] is not None else None),
            status=row["status"],
            decided_by=row["decided_by"],
            decided_at_ns=(int(row["decided_at_ns"]) if row["decided_at_ns"] is not None else None),
            decision_note=row["decision_note"],
            result=(_json_loads(row["result"], None) if row["result"] is not None else None),
            claimed_at_ns=(int(row["claimed_at_ns"]) if row["claimed_at_ns"] is not None else None),
        )

    def insert(self, rec: ApprovalRequest) -> None:
        # 静态列名(非 f-string 拼接): 消除 bandit B608 信号, 列清单与 _COLUMNS 同步维护.
        self._conn().execute(
            "INSERT INTO ai_approvals("
            "id, tool_name, args, requester, source, reason, created_at_ns, "
            "expires_at_ns, status, decided_by, decided_at_ns, decision_note, result, "
            "claimed_at_ns"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                rec.id,
                rec.tool_name,
                json.dumps(rec.args, separators=(",", ":"), default=str, allow_nan=False),
                rec.requester,
                rec.source,
                rec.reason,
                int(rec.created_at_ns),
                int(rec.expires_at_ns) if rec.expires_at_ns is not None else None,
                rec.status,
                rec.decided_by,
                int(rec.decided_at_ns) if rec.decided_at_ns is not None else None,
                rec.decision_note,
                json.dumps(rec.result, separators=(",", ":"), default=str, allow_nan=False)
                if rec.result is not None
                else None,
                int(rec.claimed_at_ns) if rec.claimed_at_ns is not None else None,
            ),
        )

    def get(self, approval_id: str) -> ApprovalRequest | None:
        row = (
            self._conn()
            .execute(f"SELECT {self._COLUMNS} FROM ai_approvals WHERE id=?", (approval_id,))
            .fetchone()
        )
        return self._row_to_req(row) if row is not None else None

    def all(self) -> list[ApprovalRequest]:
        rows = self._conn().execute(f"SELECT {self._COLUMNS} FROM ai_approvals").fetchall()
        return [self._row_to_req(r) for r in rows]

    def count_by_status(self) -> dict[str, int]:
        """按状态全量计数 (SQL GROUP BY, 不截断) — stats 口径 (R-011)."""
        rows = (
            self._conn()
            .execute("SELECT status, COUNT(*) AS n FROM ai_approvals GROUP BY status")
            .fetchall()
        )
        return {row["status"]: int(row["n"]) for row in rows}

    def decide(
        self,
        approval_id: str,
        *,
        expect: ApprovalStatus,
        new_status: ApprovalStatus,
        decided_by: str = "",
        decided_at_ns: int = 0,
        decision_note: str | None = None,
        update_decision: bool = True,
        claimed_at_ns: int | None = None,
    ) -> tuple[ApprovalRequest | None, bool]:
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                f"SELECT {self._COLUMNS} FROM ai_approvals WHERE id=?", (approval_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None, False
            if row["status"] != expect:
                conn.execute("COMMIT")
                return self._row_to_req(row), False
            # update_decision=False: 只 UPDATE status, 保留 decided_* (见内存版说明,
            # Fable5 审计 #1911 P1: approved→executing 抢占不得覆盖批准人审计字段).
            if update_decision:
                conn.execute(
                    "UPDATE ai_approvals SET status=?, decided_by=?, decided_at_ns=?, "
                    "decision_note=? WHERE id=?",
                    (new_status, decided_by, int(decided_at_ns), decision_note, approval_id),
                )
            elif claimed_at_ns is not None:
                # FA-001: 领取时间与 CAS 同事务原子写入 (跨进程无 decide/set_claimed 间隙).
                conn.execute(
                    "UPDATE ai_approvals SET status=?, claimed_at_ns=? WHERE id=?",
                    (new_status, int(claimed_at_ns), approval_id),
                )
            else:
                conn.execute(
                    "UPDATE ai_approvals SET status=? WHERE id=?",
                    (new_status, approval_id),
                )
            conn.execute("COMMIT")
        except Exception:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        updated = self._row_to_req(row)
        updated.status = new_status
        if update_decision:
            updated.decided_by = decided_by
            updated.decided_at_ns = decided_at_ns
            updated.decision_note = decision_note
        elif claimed_at_ns is not None:
            updated.claimed_at_ns = int(claimed_at_ns)
        return updated, True

    def set_result(
        self, approval_id: str, result: dict[str, Any], success: bool
    ) -> ApprovalRequest | None:
        conn = self._conn()
        new_status: ApprovalStatus = "executed" if success else "failed"
        result_json = json.dumps(result, separators=(",", ":"), default=str, allow_nan=False)
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                f"SELECT {self._COLUMNS} FROM ai_approvals WHERE id=?", (approval_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            conn.execute(
                "UPDATE ai_approvals SET result=?, status=? WHERE id=?",
                (result_json, new_status, approval_id),
            )
            conn.execute("COMMIT")
        except Exception:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        updated = self._row_to_req(row)
        updated.result = dict(result)
        updated.status = new_status
        return updated

    def attach_result(self, approval_id: str, result: dict[str, Any]) -> ApprovalRequest | None:
        conn = self._conn()
        result_json = json.dumps(result, separators=(",", ":"), default=str, allow_nan=False)
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                f"SELECT {self._COLUMNS} FROM ai_approvals WHERE id=?", (approval_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            conn.execute(
                "UPDATE ai_approvals SET result=? WHERE id=?",
                (result_json, approval_id),
            )
            conn.execute("COMMIT")
        except Exception:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        updated = self._row_to_req(row)
        updated.result = dict(result)
        return updated

    def sweep_expired(self, now_ns: int) -> None:
        # RULING-2 (2026-09-28): 与内存版同口径 —— pending 与 approved 都参与
        # 过期; execution_pending (补偿态) 与无期限记录 (expires_at_ns IS NULL)
        # 不参与。
        self._conn().execute(
            "UPDATE ai_approvals SET status='expired', decided_at_ns=? "
            "WHERE status IN ('pending', 'approved') "
            "AND expires_at_ns IS NOT NULL AND expires_at_ns < ?",
            (int(now_ns), int(now_ns)),
        )

    def evict(self, max_size: int) -> None:
        conn = self._conn()
        n = int(conn.execute("SELECT COUNT(*) FROM ai_approvals").fetchone()[0])
        if n < max_size:
            return
        drop_count = max(1, n - max_size + 1)
        conn.execute(
            "DELETE FROM ai_approvals WHERE id IN ("
            "SELECT id FROM ai_approvals WHERE status != 'pending' "
            "ORDER BY created_at_ns ASC LIMIT ?)",
            (drop_count,),
        )


# ──────────────────────────────────────────────────────────────────
# ApprovalQueue
# ──────────────────────────────────────────────────────────────────


class ApprovalQueue:
    """全局审批队列 (与 ToolRegistry 同生命周期).

    后端
    ----
    - ``persist=False`` (默认): 进程内内存(``_MemoryApprovalStore``); 单测 / 临时用途.
    - ``persist=True`` 或给定 ``db_path``: SQLite(``_SqliteApprovalStore``), 跨进程
      共享(HFT 提交 / web_monitor 审批). 生产单例 ``get_approval_queue()`` 走此路径.

    线程 / 进程模型
    ---------------
    - 写路径 (``submit`` / ``approve`` / ``reject`` / ``mark_executed``) 与读路径
      (``list`` / ``get``) 的并发控制由 store 承担: 内存版 ``RLock``, SQLite 版
      WAL + ``busy_timeout`` + ``BEGIN IMMEDIATE`` CAS.
    - 通知回调 (``_listeners``) 在 store 写成功后**进程内**异步触发 (fire-and-forget),
      回调异常被 catch 不影响主流程. 跨进程的状态变更不触发对端监听器(审批 UI 走轮询).
    """

    def __init__(
        self,
        *,
        max_size: int = 1000,
        default_ttl_seconds: float = 300.0,
        persist: bool = False,
        db_path: str | Path | None = None,
    ) -> None:
        self._listeners: list[Callable[[ApprovalRequest], Any]] = []
        # fire-and-forget 监听器 task 强引用容器: CPython 事件循环对 task 仅持弱引用,
        # 不保存引用可能被 GC 静默回收, 监听器协程半途消失且无日志 (H-13 同构;
        # 范式对齐 ai_bridge._handler_tasks / backtest_scheduler._background_tasks).
        self._notify_bg_tasks: set[asyncio.Task[None]] = set()
        self._max_size = int(max_size)
        self._default_ttl_ns = int(default_ttl_seconds * 1_000_000_000)
        if db_path is not None or persist:
            self._store: _MemoryApprovalStore | _SqliteApprovalStore = _SqliteApprovalStore(
                db_path=db_path
            )
            self._persistent = True
        else:
            self._store = _MemoryApprovalStore()
            self._persistent = False

    @property
    def is_persistent(self) -> bool:
        return self._persistent

    # ── 提交 / 决策 ────────────────────────────────────────────────

    def submit(
        self,
        *,
        tool_name: str,
        args: dict[str, Any],
        requester: str,
        source: str = "ai",
        reason: str | None = None,
        ttl_seconds: float | None = None,
    ) -> ApprovalRequest:
        """AI 入队一条 ``pending`` 请求, 返回 :class:`ApprovalRequest`.

        老的 pending 超过 ``default_ttl_seconds`` 自动 expire (惰性清理).
        """
        self._sweep_expired()
        self._enforce_max_size()
        # 债-21 (2026-09-14): pending 幂等 —— 同 (tool, 规范化 args, requester)
        # 已有未决请求时返回既有记录: LLM 把 pending 当 error 重试不再堆积
        # 重复审批(逐条人工批准 = 重复真单)。终态后允许重新提交。
        args_key = json.dumps(
            dict(args), sort_keys=True, default=str, ensure_ascii=False, allow_nan=False
        )
        for existing in self._store.all():
            if (
                existing.status == "pending"
                and existing.tool_name == tool_name
                and existing.requester == str(requester or "")
                and json.dumps(
                    existing.args, sort_keys=True, default=str, ensure_ascii=False, allow_nan=False
                )
                == args_key
            ):
                logger.info(
                    "ApprovalQueue: pending 幂等命中 id=%s tool=%s requester=%s, 复用既有记录",
                    existing.id,
                    tool_name,
                    requester,
                )
                return existing
        now_ns = time.time_ns()
        ttl_ns = int(
            (ttl_seconds * 1_000_000_000) if ttl_seconds is not None else self._default_ttl_ns
        )
        rec = ApprovalRequest(
            id=uuid.uuid4().hex,
            tool_name=tool_name,
            args=dict(args),
            requester=str(requester or ""),
            source=str(source or "ai"),
            reason=reason,
            created_at_ns=now_ns,
            expires_at_ns=(now_ns + ttl_ns) if ttl_ns > 0 else None,
        )
        self._store.insert(rec)
        logger.info(
            "ApprovalQueue: 入队 id=%s tool=%s requester=%s ttl=%.1fs",
            rec.id,
            tool_name,
            requester,
            ttl_ns / 1e9,
        )
        self._notify(rec)
        return rec

    def supersede_pending_by_intent(
        self,
        *,
        tool_name: str,
        args: dict[str, Any],
        requester: str,
        decided_by: str,
        note: str,
    ) -> list[str]:
        """BS-S02-c（业务状态专项 20260928）: 预授权执行前取代同意图未决审批.

        场景：同一 (tool, args, requester) 已有 ``pending`` 人审记录，随后管理员
        建立预授权规则、LLM 重试命中预授权直接执行——旧 pending 若不处理，管理
        员事后批准会**二次执行同一意图**（I01/I02 违反）。本方法在预授权执行前
        把同意图 pending 记录 CAS 迁 ``rejected``（终态，后续批准被幂等闸拒），
        决策人与备注显式标注「已被预授权取代」。

        与 :meth:`submit` 的 pending 幂等（债-21）同一 args 规范化口径。
        返回被取代的 approval id 列表（空列表 = 无未决同意图记录）。
        """
        args_key = json.dumps(
            dict(args), sort_keys=True, default=str, ensure_ascii=False, allow_nan=False
        )
        superseded: list[str] = []
        for existing in self._store.all():
            if existing.status != "pending" or existing.tool_name != tool_name:
                continue
            if existing.requester != str(requester or ""):
                continue
            if (
                json.dumps(
                    existing.args,
                    sort_keys=True,
                    default=str,
                    ensure_ascii=False,
                    allow_nan=False,
                )
                != args_key
            ):
                continue
            rec, changed = self._store.decide(
                existing.id,
                expect="pending",
                new_status="rejected",
                decided_by=decided_by,
                decided_at_ns=time.time_ns(),
                decision_note=note,
            )
            if changed and rec is not None:
                superseded.append(existing.id)
                logger.info(
                    "ApprovalQueue: 预授权取代同意图 pending id=%s tool=%s requester=%s",
                    existing.id,
                    tool_name,
                    requester,
                )
                self._notify(rec)
        return superseded

    def approve(
        self,
        approval_id: str,
        *,
        approver: str,
        note: str | None = None,
    ) -> ApprovalRequest | None:
        """人审批准. 将状态置为 ``approved``; 真实执行由 ApprovalGate 推动.

        幂等: 仅当当前为 ``pending`` 时迁移(CAS); 已决策的请求直接返回当前记录,
        状态不变、不重复通知监听器. 过期检查 (FA-002) 由 ``approve_cas`` 承载,
        本壳与路由直调 ``approve_cas`` 两处入口同源生效.
        """
        rec, _changed = self.approve_cas(approval_id, approver=approver, note=note)
        return rec

    def approve_cas(
        self,
        approval_id: str,
        *,
        approver: str,
        note: str | None = None,
    ) -> tuple[ApprovalRequest | None, bool]:
        """approve 的 CAS 版: 返回 ``(rec, changed)``.

        ``changed=False`` 表示记录未被本次调用迁移 (已决策/不存在), 调用方
        (Web 审批路由) 据此跳过执行与审计, 避免幂等重入重复触发真实工具 (R-001).
        FA-002 (2026-08-16): 已过期但尚未被惰性 sweep 覆盖的 pending 不得批准,
        先 CAS 迁 ``expired`` 再返回 (与 sweep_expired 竞争时败者以现态返回);
        过期前置放本方法 (而非 approve 壳) —— 路由层直调 approve_cas,
        放壳会被直调绕过.
        """
        now_ns = time.time_ns()
        cur = self._store.get(approval_id)
        if (
            cur is not None
            and cur.status == "pending"
            and cur.expires_at_ns is not None
            and now_ns > cur.expires_at_ns
        ):
            self._store.decide(
                approval_id,
                expect="pending",
                new_status="expired",
                update_decision=False,
            )
            return self._store.get(approval_id), False
        rec, changed = self._store.decide(
            approval_id,
            expect="pending",
            new_status="approved",
            decided_by=str(approver or ""),
            decided_at_ns=time.time_ns(),
            decision_note=note,
        )
        if rec is None:
            return None, False
        if changed:
            logger.info("ApprovalQueue: 批准 id=%s approver=%s", approval_id, approver)
            self._notify(rec)
        return rec, changed

    def reject(
        self,
        approval_id: str,
        *,
        approver: str,
        note: str | None = None,
    ) -> ApprovalRequest | None:
        """人审拒绝 (幂等; 仅当 ``pending`` 时迁移)."""
        rec, changed = self._store.decide(
            approval_id,
            expect="pending",
            new_status="rejected",
            decided_by=str(approver or ""),
            decided_at_ns=time.time_ns(),
            decision_note=note,
        )
        if rec is None:
            return None
        if changed:
            logger.info("ApprovalQueue: 拒绝 id=%s approver=%s", approval_id, approver)
            self._notify(rec)
        return rec

    def claim_for_execution(self, approval_id: str) -> tuple[ApprovalRequest | None, bool]:
        """原子领取一条可执行记录 (2026-07-12 双执行修复; 2026-07-13 补偿态).

        ``approved|execution_pending → executing`` 的 CAS: 只有一个调用者能赢得
        迁移 (won=True). ``execution_pending`` 供 IPC 通道失败后的重试路径。
        领取时同事务写入 ``claimed_at_ns`` (FA-001, 2026-08-16): reclaim 以此为
        锚, 消除「批准滞留后重试的执行被立即误回收」窗口.

        Returns
        -------
        (rec, won)
            ``rec is None`` = 记录不存在; ``won`` = 本次是否赢得 →executing.
        """
        # RULING-2 (2026-09-28 用户裁决实施): 已过期的 approved 在领取边界拒绝
        # —— 先 CAS 迁 expired 再返回 (对齐 approve_cas 的 FA-002 模式: 过期
        # 前置防直调绕过惰性 sweep)。无期限 (expires_at_ns=None) 不受影响。
        cur = self._store.get(approval_id)
        if (
            cur is not None
            and cur.status == "approved"
            and cur.expires_at_ns is not None
            and time.time_ns() > cur.expires_at_ns
        ):
            self._store.decide(
                approval_id,
                expect="approved",
                new_status="expired",
                update_decision=False,
            )
            expired_rec = self._store.get(approval_id)
            logger.warning(
                "ApprovalQueue: 拒绝领取已过期 approved id=%s expires_at_ns=%s",
                approval_id,
                cur.expires_at_ns,
            )
            return expired_rec, False
        # update_decision=False: 保留人审批准人审计字段; claimed_at_ns 与 CAS 原子写入
        rec, won = self._store.decide(
            approval_id,
            expect="approved",
            new_status="executing",
            update_decision=False,
            claimed_at_ns=time.time_ns(),
        )
        if won or rec is None:
            return rec, won
        if rec.status == "execution_pending":
            # FA-001 (2026-08-16): 曾被领取并被孤儿回收 (claimed_at_ns 在) 的记录
            # 拒绝自动再领取 —— 首执行者的真实结果可能仍在途/已完成, 自动重试即
            # 第二次真实下单; 此类记录须人工重新提交审批 (fail-closed).
            if rec.claimed_at_ns is not None:
                logger.warning(
                    "ApprovalQueue: 拒绝二次领取 (曾被孤儿回收) id=%s claimed_at_ns=%s",
                    approval_id,
                    rec.claimed_at_ns,
                )
                return rec, False
            return self._store.decide(
                approval_id,
                expect="execution_pending",
                new_status="executing",
                update_decision=False,
                claimed_at_ns=time.time_ns(),
            )
        return rec, False

    def mark_execution_channel_failed(
        self,
        approval_id: str,
        *,
        error: str,
    ) -> ApprovalRequest | None:
        """人审已过但执行通道失败 → ``approved → execution_pending`` + 告警留痕.

        避免裸 ``approved`` 滞留、无人知晓也无法重试的资金断环。
        """
        rec, changed = self._store.decide(
            approval_id,
            expect="approved",
            new_status="execution_pending",
            update_decision=False,
        )
        if rec is None:
            return None
        err_payload = {
            "success": False,
            "error": f"execution_channel_failed: {error}",
            "needs_retry": True,
        }
        if changed or rec.status == "execution_pending":
            updated = self._store.attach_result(approval_id, err_payload)
            logger.critical(
                "ApprovalQueue: 执行通道失败 → execution_pending id=%s error=%s",
                approval_id,
                error,
            )
            final = updated or rec
            self._notify(final)
            return final
        return rec

    def reclaim_stale_executing(self, *, ttl_sec: float = 300.0) -> int:
        """孤儿 ``executing`` → ``execution_pending``, 供补偿重试.

        进程在 claim 后、mark_executed 前崩溃会永久卡在 executing; 本方法在
        list/submit 惰性清扫时调用.
        """
        now = time.time_ns()
        cutoff = now - int(ttl_sec * 1_000_000_000)
        n = 0
        for rec in list(self._store.all()):
            if rec.status != "executing":
                continue
            # FA-001 (2026-08-16): executing 以领取时间 claimed_at_ns 为锚判孤儿;
            # 历史行无该字段 (修复前 claim 的 executing / 升级瞬间在途) 退化为旧锚
            # decided_at_ns(人审时间) / created 兜底.
            started = int(rec.claimed_at_ns or rec.decided_at_ns or rec.created_at_ns or 0)
            if started > cutoff:
                continue
            moved, ok = self._store.decide(
                rec.id,
                expect="executing",
                new_status="execution_pending",
                update_decision=False,
            )
            if ok and moved is not None:
                # F-3451-B1 (2026-08-16 独立审计): 有领取戳的回收记录已被 claim
                # 守卫拒绝自动重试(FA-001 fail-closed), payload 不得再宣称
                # needs_retry —— 否则 UI 引导重试必被拒, 死端循环; legacy 行
                # (无领取戳)自动重试仍放行, 语义不变.
                auto_retryable = rec.claimed_at_ns is None
                reclaim_payload: dict[str, Any] = {
                    "success": False,
                    "error": "stale_executing_reclaimed",
                    "needs_retry": auto_retryable,
                }
                if not auto_retryable:
                    reclaim_payload["manual_reapproval_required"] = True
                self._store.attach_result(rec.id, reclaim_payload)
                logger.warning(
                    "ApprovalQueue: 回收孤儿 executing → execution_pending id=%s",
                    rec.id,
                )
                self._notify(moved)
                n += 1
        return n

    def mark_executed(self, approval_id: str, result: dict[str, Any]) -> None:
        """由 ApprovalGate 在真实工具调用完毕后写入结果.

        审计-006 修复: 仅当状态为 ``approved`` 或 ``executing`` 时才允许标记为
        executed/failed, 防止被拒绝/过期/仍在 pending 的请求被误执行. ``executing``
        是 ``execute_approved`` 领取后的中间态 (2026-07-12); 直接 ``approve`` 后调
        ``mark_executed`` 的既有调用方仍以 ``approved`` 进入, 契约不变.
        FA-001 (2026-08-16): 被孤儿回收 (execution_pending 且曾被领取) 后到达的
        迟到**真实结果**必须落终态 —— 丢弃会留下「可重试」记录诱导第二次真实下单.
        """
        rec = self._store.get(approval_id)
        if rec is None:
            return
        late_after_reclaim = rec.status == "execution_pending" and rec.claimed_at_ns is not None
        if rec.status not in ("approved", "executing") and not late_after_reclaim:
            logger.warning(
                "ApprovalQueue.mark_executed: 状态守卫拒绝, id=%s 当前状态=%s "
                "(期望 approved/executing)",
                approval_id,
                rec.status,
            )
            return
        rec = self._store.set_result(approval_id, dict(result), bool(result.get("success", False)))
        if rec is None:
            return
        self._notify(rec)

    # ── 查询 ───────────────────────────────────────────────────────

    def get(self, approval_id: str) -> ApprovalRequest | None:
        return self._store.get(approval_id)

    def list(
        self,
        *,
        status: ApprovalStatus | None = None,
        tool_name: str | None = None,
        limit: int = 100,
    ) -> list[ApprovalRequest]:
        self._sweep_expired()
        items = self._store.all()
        if status:
            items = [r for r in items if r.status == status]
        if tool_name:
            items = [r for r in items if r.tool_name == tool_name]
        # 倒序 (最新优先)
        items.sort(key=lambda r: r.created_at_ns, reverse=True)
        return items[: max(1, min(int(limit), 1000))]

    def pending_count(self) -> int:
        self._sweep_expired()
        return sum(1 for r in self._store.all() if r.status == "pending")

    def count_by_status(self) -> dict[str, int]:
        """按状态全量计数 (store 侧 GROUP BY, 不截断) — stats 路由口径 (R-011)."""
        self._sweep_expired()
        return self._store.count_by_status()

    # ── 监听器 ──────────────────────────────────────────────────────

    def register_listener(self, fn: Callable[[ApprovalRequest], Any]) -> None:
        if fn not in self._listeners:
            self._listeners.append(fn)

    def unregister_listener(self, fn: Callable[[ApprovalRequest], Any]) -> None:
        """反注册监听器 (K-011, 2026-08-16: 公开 API —— explain bindings 的
        unbind 旧路径戳私有 ``_listeners``, 上游改名即被静默吞掉)."""
        if fn in self._listeners:
            self._listeners.remove(fn)

    def _notify(self, rec: ApprovalRequest) -> None:
        for fn in list(self._listeners):
            try:
                ret = fn(rec)
                if asyncio.iscoroutine(ret):
                    try:
                        loop = asyncio.get_running_loop()
                        task = loop.create_task(_safe_await(ret, fn))
                        self._notify_bg_tasks.add(task)
                        task.add_done_callback(self._notify_bg_tasks.discard)
                    except RuntimeError:
                        ret.close()
            except Exception:
                logger.exception("ApprovalQueue 监听器 %s 抛异常", getattr(fn, "__name__", fn))

    # ── 清理 ────────────────────────────────────────────────────────

    def _sweep_expired(self) -> None:
        self._store.sweep_expired(time.time_ns())
        # 顺带回收孤儿 executing (默认 5min)
        try:
            from my_trader_pkg.env_utils import env_float

            ttl = env_float("MT_APPROVAL_STALE_EXECUTING_SEC", 300.0)
        except Exception:
            ttl = 300.0
        self.reclaim_stale_executing(ttl_sec=float(ttl))

    def _enforce_max_size(self) -> None:
        """超 max_size 时按 created_at 删最老的非 pending."""
        self._store.evict(self._max_size)


async def _safe_await(coro: Any, fn: Any) -> None:
    try:
        await coro
    except Exception:
        logger.exception("ApprovalQueue 异步监听器 %s 抛异常", getattr(fn, "__name__", fn))


# ──────────────────────────────────────────────────────────────────
# ApprovalGate
# ──────────────────────────────────────────────────────────────────


class ApprovalGate:
    """ToolRegistry 的审批包装器.

    使用方式
    --------
    替代直接 ``registry.invoke()`` 的调用方:

    ::

        gate = ApprovalGate(registry, queue)
        result = await gate.invoke_with_approval(
            "submit_order",
            source="ai",
            caller_role="trader",
            instrument_id="600519.SH",
            side="BUY",
            quantity=100,
            price=1700.0,
        )
        # 若 schema.require_confirmation=True:
        #   result = {"success": False, "pending_approval_id": "...", "status": "pending"}
        # 否则直接走 registry.invoke 返回
    """

    def __init__(
        self,
        registry: Any,
        queue: ApprovalQueue,
        *,
        remote_invoke: Any | None = None,
    ) -> None:
        self._registry = registry
        self._queue = queue
        # AI Service / MCP 进程: 写工具本地只有 StubDispatcher, 真执行须经 HFT IPC.
        self._remote_invoke = remote_invoke

    @property
    def queue(self) -> ApprovalQueue:
        return self._queue

    def set_remote_invoke(self, remote_invoke: Any | None) -> None:
        """注入跨进程执行入口 (典型: ``AIIPCClient.invoke_tool`` 包装)."""
        self._remote_invoke = remote_invoke

    async def _execute_tool(
        self,
        name: str,
        *,
        source: str,
        caller_role: str | None,
        **args: Any,
    ) -> dict[str, Any]:
        """真正执行工具: 优先 remote_invoke, 本地 Stub 结果 fail-closed 拒绝."""
        if self._remote_invoke is not None:
            result = self._remote_invoke(name, source=source, caller_role=caller_role, **args)
            if asyncio.iscoroutine(result):
                result = await result
            if not isinstance(result, dict):
                return {
                    "success": False,
                    "error": f"remote_invoke_returned_non_dict: {type(result).__name__}",
                }
            return result

        result = await self._registry.invoke(name, source=source, caller_role=caller_role, **args)
        if not isinstance(result, dict):
            return {
                "success": False,
                "error": f"registry_returned_non_dict: {type(result).__name__}",
            }
        err = str(result.get("error") or "")
        if "stub_dispatcher_not_executed" in err:
            return {
                "success": False,
                "error": (
                    "local_stub_refused: 写工具须经 HFT IPC 执行; "
                    "请连接 HFT 并 ApprovalGate.set_remote_invoke, "
                    "或在 HFT 进程内调用 ApprovalGate"
                ),
                "needs_hft": True,
            }
        return result

    async def invoke_with_approval(
        self,
        name: str,
        *,
        source: str = "ai",
        caller_role: str | None = None,
        reason: str | None = None,
        ttl_seconds: float | None = None,
        **args: Any,
    ) -> dict[str, Any]:
        """带审批的工具调用入口.

        - 若工具 ``require_confirmation=True``: 入队返回 pending
        - 否则: 直接执行 (``remote_invoke`` 或 ``ToolRegistry.invoke``)

        AI-P0-03 复审(2026-06-11): 旧版 ``_pre_authorized`` 形参实际可被外部
        kwargs 注入(改名加 ``_`` 前缀不构成机制隔离),且 ``execute_approved``
        已改走 ``registry.invoke``、生产内部无人再传 —— 参数整体移除,并防御性
        剥离 args 中的同名键:任何来源都无法经本入口绕过审批。
        """
        args.pop("_pre_authorized", None)  # 防 kwargs 注入绕过审批
        schema = self._registry.get_schema(name)
        if schema is None:
            result = {"success": False, "error": f"unknown tool: {name!r}"}
            # A-013: 审计要点"覆盖每次调用(含拒绝)" —— 未知工具尝试也须留痕
            record_event(
                tool_name=name,
                source=source,
                args=args,
                result=result,
                caller_role=caller_role,
            )
            return result

        # XA-016/A-011 (2026-08-16): 提交期 rbac 预检 —— caller_role 不在工具
        # rbac_scope 内的调用入队前 fail-fast 拒绝 (此前入队/预授权都能成功,
        # 人批准后执行却恒 rbac_denied —— 审批闭环断环).
        rbac_scope = list(getattr(schema, "rbac_scope", None) or [])
        if rbac_scope and caller_role not in rbac_scope:
            return {
                "success": False,
                "error": (
                    f"rbac_denied: tool {name!r} requires role in {rbac_scope!r}, "
                    f"caller={caller_role!r} (提交期预检)"
                ),
            }

        need_approval = bool(getattr(schema, "require_confirmation", False))
        if not need_approval:
            return await self._execute_tool(name, source=source, caller_role=caller_role, **args)

        # 批量预授权: 命中规则 → 跳过人工队列, 仍走 HFT 真执行 (风控不可绕过)
        try:
            from my_trader_pkg.env_utils import env_truthy_strict_one

            # XA-029 (2026-08-16): 严格 "1" 语义, 与 live gate 口径一致 ——
            # env_bool 会把 true/yes/on 当开, 误置即整体打开免审批面.
            if env_truthy_strict_one("MT_BATCH_PRE_AUTH"):
                from my_trader_pkg.ai_tools.batch_pre_auth import get_batch_pre_auth_store

                hit = get_batch_pre_auth_store().match(name, args)
                if hit is not None:
                    if getattr(schema, "side_effect", "read") == "destructive":
                        # A-002: destructive 工具 (failover/restart/ab_archive/合规限额)
                        # 即使命中预授权规则也不得免审批 —— 转人工队列
                        logger.warning(
                            "ApprovalGate: 预授权规则 %s 命中 destructive 工具 %s, "
                            "禁止免审批 → 转人工审批队列",
                            hit.id,
                            name,
                        )
                    else:
                        logger.info(
                            "ApprovalGate: 预授权命中 rule=%s tool=%s → execute (remote=%s)",
                            hit.id,
                            name,
                            self._remote_invoke is not None,
                        )
                        # BS-S02-c（业务状态专项 20260928）: 预授权执行前取代
                        # 同意图未决人审记录——否则旧 pending 事后被批准会二次执行
                        # 同一意图（submit 的 pending 幂等只防重复入队，不防
                        # 「入队在前、预授权命中在后」的交错）。被取代记录经
                        # 终态迁移，批准侧幂等闸拒之。
                        try:
                            _note = "已被预授权规则取代: " + str(hit.id)
                            superseded = self._queue.supersede_pending_by_intent(
                                tool_name=name,
                                args=args,
                                requester=str(caller_role or "ai"),
                                decided_by="pre_auth_supersede",
                                note=_note,
                            )
                            if superseded:
                                logger.warning(
                                    "ApprovalGate: 预授权执行取代 %d 条同意图 pending: %s",
                                    len(superseded),
                                    superseded,
                                )
                        except Exception:
                            # 取代失败不阻断预授权执行本身，但留痕（残余窗口=旧
                            # pending 仍可被批准，管理员批准时人工核对）。
                            logger.exception(
                                "ApprovalGate: 预授权取代同意图 pending 失败（旧记录仍可被批准）"
                            )
                        result = await self._execute_tool(
                            name, source=source, caller_role=caller_role, **args
                        )
                        if isinstance(result, dict):
                            result = {
                                **result,
                                "pre_authorized": True,
                                "pre_auth_rule_id": hit.id,
                            }
                        return result
        except Exception:
            logger.exception("ApprovalGate: 预授权匹配异常, fail-closed 走人工审批")

        rec = self._queue.submit(
            tool_name=name,
            args=args,
            requester=str(caller_role or "ai"),
            source=source,
            reason=reason,
            ttl_seconds=ttl_seconds,
        )
        return {
            "success": False,
            "status": "pending",
            "pending_approval_id": rec.id,
            "tool_name": name,
            "expires_at_ns": rec.expires_at_ns,
            "message": "AI tool call queued for human approval",
        }

    async def execute_approved(self, approval_id: str) -> dict[str, Any]:
        """执行已批准的请求 (Web 路由 / IPC 收到 approve 后调用).

        并发安全 (2026-07-12 双执行修复)
        --------------------------------
        先用 ``claim_for_execution`` 做 ``approved → executing`` 的原子 CAS 抢占,
        **只有赢家**才继续调 ``ToolRegistry.invoke`` 真实下单; 并发的其他执行者
        (Web↔Web / Web↔IPC) 拿到 won=False 直接返回 ``unexpected_status``, 不下单。
        这修掉了此前 "两个执行者都读到 approved → 都 invoke → 双重下单" 的 TOCTOU。

        - 领取失败 (记录不存在 / 非 approved) → fail-closed 返回, 不 invoke
        - invoke 抛异常 → 标记 ``failed`` (状态不残留在 executing), 返回失败 dict
        - 成功 → 结果写回, 状态 ``executing → executed``
        """
        claimed, won = self._queue.claim_for_execution(approval_id)
        if claimed is None:
            # A-013: 审计留痕 (审批不存在, 无记录可执行)
            record_event(
                tool_name="execute_approved",
                source="human",
                args={"approval_id": approval_id},
                result={"success": False, "error": "approval_not_found"},
            )
            return {"success": False, "error": "approval_not_found"}
        if not won:
            # 并发执行者已抢先领取 (executing) 或已终态 —— 本调用绝不重复下单
            result = {
                "success": False,
                "error": f"unexpected_status: {claimed.status}",
                "status": claimed.status,
            }
            # A-013: 抢占失败审计留痕 (含目标工具与参数, 供对账)
            record_event(
                tool_name=claimed.tool_name,
                source=claimed.source,
                args=claimed.args,
                result=result,
                caller_role=claimed.requester,
            )
            return result
        # 已独占 executing, 只有本调用会触达真实工具。
        # AI-P0-03: 走 _execute_tool 而非 invoke_with_approval (审批已过, 不二次入队)。
        # XA-016/A-011 (2026-08-16): 批准期 rbac 预检 —— 执行前确认 requester 角色
        # 在工具 rbac_scope 内, 不在则拒绝执行并落 failed (审批闭环 fail-fast,
        # 不再让执行段静默 rbac_denied)。
        schema_getter = getattr(self._registry, "get_schema", None)
        schema = schema_getter(claimed.tool_name) if schema_getter is not None else None
        rbac_scope = list(getattr(schema, "rbac_scope", None) or []) if schema is not None else []
        if rbac_scope and claimed.requester not in rbac_scope:
            fail = {
                "success": False,
                "error": (
                    f"rbac_denied: tool {claimed.tool_name!r} requires role in "
                    f"{rbac_scope!r}, caller={claimed.requester!r} (批准期预检)"
                ),
            }
            self._queue.mark_executed(approval_id, fail)
            return fail
        try:
            result = await self._execute_tool(
                claimed.tool_name,
                source=claimed.source,
                caller_role=claimed.requester,
                **claimed.args,
            )
        except asyncio.CancelledError:
            # E-001 (2026-08-16): 断连/idle 取消在途执行 (ai_bridge dispatch_task.cancel) 时,
            # claim 已完成而 mark_executed 未跑 → 记录悬空 executing, 300s 后被
            # reclaim_stale_executing 放回 execution_pending 可再执行 —— 若首单已发柜台
            # 即双下单窗口。取消必须落终态 failed (fail-closed: 不自动回收重试, 由人工
            # 核对柜台成流浪后决定是否重发), 然后 re-raise 保持取消语义。
            fail = {
                "success": False,
                "error": "interrupted: 执行被取消 (连接断开/超时), 请人工核对实际成交后再决定重发",
            }
            self._queue.mark_executed(approval_id, fail)
            logger.warning(
                "ApprovalGate.execute_approved: 执行被取消, 已落终态 failed id=%s tool=%s",
                approval_id,
                claimed.tool_name,
            )
            raise
        except Exception as e:
            # invoke 抛异常: 把状态从 executing 落到 failed, 不留孤儿中间态
            logger.exception("ApprovalGate.execute_approved: 工具调用异常 id=%s", approval_id)
            fail = {"success": False, "error": f"invoke_error: {e}"}
            self._queue.mark_executed(approval_id, fail)
            return fail
        self._queue.mark_executed(approval_id, result)
        return result


# ──────────────────────────────────────────────────────────────────
# 全局单例
# ──────────────────────────────────────────────────────────────────

_queue: ApprovalQueue | None = None
_queue_lock = threading.Lock()


def _approval_persist_enabled() -> bool:
    """生产单例是否落 SQLite(跨进程共享). 默认开; 可由 ``MT_APPROVAL_PERSIST=0`` 关.

    关掉 = 退回进程内内存单例(历史行为) —— 仅用于不需要跨进程的精简部署 / 排障.
    四进程拓扑(AI 写工具审批闭环)必须开, 否则 web_monitor 看不到 HFT 入队的 pending.
    """
    try:
        from my_trader_pkg.env_utils import env_bool

        return env_bool("MT_APPROVAL_PERSIST", True)
    except Exception:
        # env_utils 不可用(早期启动 / 极简环境)时, 默认仍走持久化(安全闭环优先).
        import os

        return os.environ.get("MT_APPROVAL_PERSIST", "1").strip().lower() not in (
            "0",
            "false",
            "no",
            "off",
        )


def get_approval_queue() -> ApprovalQueue:
    global _queue
    if _queue is None:
        with _queue_lock:
            if _queue is None:
                _queue = ApprovalQueue(persist=_approval_persist_enabled())
    return _queue


# K-002 (2026-08-16) 的 explain TraceStore 绑定点已随 DSH 迁移 (#3571 删除
# python/ai/ 全包) 于 2026-08-18 移除: ai.explain.bindings 不存在后, 每次
# 审批队列初始化都会 ModuleNotFoundError 被吞成异常日志 —— 审计溯源实际
# 早已失效, 只剩日志噪音(24h 审计发现④, 清偿口径同 #3577 对 rlhf 死 import
# 的整段移除)。恢复决策链时间轴需在新归宿重建 TraceStore 后再接绑定。


def reset_approval_queue() -> None:
    """仅测试使用."""
    global _queue
    _queue = None


__all__ = [
    "ApprovalGate",
    "ApprovalQueue",
    "ApprovalRequest",
    "ApprovalStatus",
    "get_approval_queue",
    "reset_approval_queue",
]
