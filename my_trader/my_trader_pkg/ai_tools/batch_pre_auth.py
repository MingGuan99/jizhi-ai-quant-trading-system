"""批量预授权 (架构 §3.3 第 4 条).

命中规则的写工具调用可跳过人工审批,直接 ``ToolRegistry.invoke`` —— **仍**走
``PreTradeRiskPipeline`` / ``MT_LIVE_TRADING_ALLOW``,不可绕过资金铁律.

门控
----
``MT_BATCH_PRE_AUTH=0`` (默认关). 生产显式 ``=1`` 且存在未过期规则时才 match.
规则创建必须经管理 API / admin 调用方,不得由 AI 自建.
"""

from __future__ import annotations

import logging
import math
import sqlite3
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.ai_tools.batch_pre_auth")


@dataclass(slots=True)
class BatchPreAuthorizationRule:
    """单条预授权规则.

    例: 未来 30 分钟内, 600519.SH BUY 名义额 ≤ 100 万自动批准.
    """

    id: str
    tool_name: str
    instrument_id: str
    side: str  # BUY / SELL / *
    max_notional: float
    ttl_until_ns: int
    created_by: str
    created_at_ns: int = 0
    note: str = ""
    enabled: bool = True
    # RULING-3 (2026-09-28 用户裁决实施): 账户维度 —— 空/""/"*" = 全部账户
    # (单账户用户行为不变); 绑定具体账户后, 名义额只授权该账户, 异账户与
    # 未显式给账户 (默认账户是隐式账户, 归属执行期才解析) 一律不命中。
    account_id: str = ""

    def __post_init__(self) -> None:
        if not self.id:
            self.id = uuid.uuid4().hex
        if not self.created_at_ns:
            self.created_at_ns = time.time_ns()
        self.side = str(self.side or "*").upper()
        self.instrument_id = str(self.instrument_id or "").strip()
        self.tool_name = str(self.tool_name or "").strip()
        self.account_id = str(self.account_id or "").strip()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def match(self, tool_name: str, args: dict[str, Any], *, now_ns: int | None = None) -> bool:
        if not self.enabled:
            return False
        now = now_ns if now_ns is not None else time.time_ns()
        if now > int(self.ttl_until_ns):
            return False
        if not self.tool_name:
            # A-002: 空 tool_name 曾是"任意工具"通配 —— 关闭通配, 规则必须指名工具
            # (直构畸形规则在此兜底 fail-closed; 入库路径由 add() 强校验)
            return False
        if self.tool_name != tool_name:
            return False
        inst = str(args.get("instrument_id") or "").strip()
        if self.instrument_id and self.instrument_id != "*" and self.instrument_id != inst:
            return False
        side = str(args.get("side") or "").upper()
        if self.side not in ("*", "") and self.side != side:
            return False
        # RULING-3: 账户维度 —— 与 instrument_id 同型的 fail-closed 匹配
        if self.account_id and self.account_id != "*":
            acct = str(args.get("account_id") or "").strip()
            if self.account_id != acct:
                return False
        try:
            qty = float(args.get("quantity") or args.get("total_qty") or args.get("qty") or 0)
            px_raw = args.get("price")
            px = float(px_raw) if px_raw is not None else 0.0
        except (TypeError, ValueError):
            # 金额字段不可解析 → 无法确认名义额 → fail-closed
            return False
        if not (math.isfinite(qty) and math.isfinite(px)):
            # AR-01 (独立审计): NaN/Inf 与任何比较恒 False —— 不做本检查时
            # NaN 数量/价格 ('nan' 字符串可被 float() 解析) 会同时穿透
            # px/qty 下限检查与 notional 上限比较 → 名义额不可确认必须 fail-closed
            return False
        if px <= 0:
            # A-001: 市价单/无金额信息无法确认名义额, 不得用股数作弱代理
            # (100 股茅台 ≈ 17 万实盘名义额, 弱代理会把额度护栏击穿) → fail-closed
            return False
        if qty <= 0:
            # 无有效数量同样无法确认名义额 → fail-closed
            return False
        notional = abs(qty * px)
        # N1 (2026-08-16): max_notional<=0/NaN 的「无上限」契约已在 F-A10 修复中
        # 废除 (_load_db 对存量规则加载即失效)。本方法对直构/纯内存降级路径同样
        # fail-closed —— 否则 DB 挂载失败降级纯内存时, 0/NaN 上限规则仍恒放行;
        # NaN 上限在原式 ``not (NaN > 0 and ...)`` 下也是恒 True。
        cap = float(self.max_notional)
        if not (math.isfinite(cap) and cap > 0):
            return False
        return notional <= cap


class BatchPreAuthorizationStore:
    """内存 + 可选 SQLite 持久化的规则库."""

    def __init__(self, *, db_path: str | Path | None = None) -> None:
        self._lock = threading.RLock()
        self._rules: dict[str, BatchPreAuthorizationRule] = {}
        self._db_path = Path(db_path) if db_path else None
        self._watch_conn: sqlite3.Connection | None = None
        self._data_version: int = 0
        if self._db_path is not None:
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            self._init_db()
            self._watch_conn = self._conn()  # 常开观察连接: PRAGMA data_version 的载体
            self._data_version = self._watch_data_version()
            self._load_db()

    def _conn(self) -> sqlite3.Connection:
        assert self._db_path is not None
        # 二轮修复 (F-A03 后续): _watch_conn 是跨调用常开的观察连接, 若被非构造线程
        # 使用 (Web 线程池 / executor 调 match), 默认 check_same_thread 会直接
        # ProgrammingError。所有连接访问均已在 self._lock 内串行, 关闭校验是安全的。
        conn = sqlite3.connect(str(self._db_path), timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        # 存储层横切审计 (§7.5 连接面补齐): ai_batch_pre_auth.db 跨进程共享
        # (Web/AI 写 + HFT _watch_conn/_load_db 读), 沿用默认 rollback journal 时
        # 任一方提交期间另一进程的读都会 database is locked。补 WAL。
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def _init_db(self) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ai_batch_pre_auth (
                    id TEXT PRIMARY KEY,
                    tool_name TEXT NOT NULL,
                    instrument_id TEXT NOT NULL,
                    side TEXT NOT NULL,
                    max_notional REAL NOT NULL,
                    ttl_until_ns INTEGER NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at_ns INTEGER NOT NULL,
                    note TEXT,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    account_id TEXT NOT NULL DEFAULT ''
                )
                """
            )
            # RULING-3: 存量库迁移 —— 无 account_id 列时补列 (旧行默认 ''
            # = 全部账户, 行为不变)。SQLite 无 ADD COLUMN IF NOT EXISTS。
            cols = {r[1] for r in conn.execute("PRAGMA table_info(ai_batch_pre_auth)")}
            if "account_id" not in cols:
                conn.execute(
                    "ALTER TABLE ai_batch_pre_auth ADD COLUMN account_id TEXT NOT NULL DEFAULT ''"
                )

    def _watch_data_version(self) -> int:
        """SQLite 官方跨连接(含跨进程)变更计数器.

        F-A03 修复根因 (2026-08-16): Windows 上 st_mtime_ns 实测 200 次快速写库
        36% 概率不变 (NTFS 元数据粒度/延迟刷新), mtime 单信号会漏判跨进程增删。
        PRAGMA data_version 在任何「其他连接提交修改」后递增, 是 SQLite 为该场景
        设计的权威信号 —— 本机跨进程实验验证: 子进程写库后观察连接 1 → 2。
        """
        assert self._watch_conn is not None
        return int(self._watch_conn.execute("PRAGMA data_version").fetchone()[0])

    def _load_db(self) -> None:
        """以 SQLite 为唯一真源整体重建内存规则表 (F-057, 2026-08-16).

        修复前本方法只在进程启动时调用一次, 跨进程(Web 进程增删规则、
        HFT 进程 match)的变更永远不可见: 新增规则不生效, **删除(撤销)不生效**,
        安全方向的撤销被陈旧内存吞掉。现改为整体替换 self._rules 而非增量合并,
        保证内存与落库状态一致。

        F-A03 (2026-08-16): 先读后判存在 TOCTOU —— 对端恰在 SELECT 之后、
        版本判定之前写库时, 本方法会把新版本记成已加载状态, 该次变更(如撤销)
        在下次写库前无限期不可见。改为 pre/post 双 data_version: 不一致则重试
        (至多 3 次), 仍不一致属持续写库的极端场景, 以进入循环前的读数收尾
        (该读数 ≤ 任何后续提交, 下次 stale 检查必触发重载, 不漏检)。

        二轮修复 (F-A03 残留): 记录版本必须用循环内已判定稳定的读数, 不得在
        循环外再读一次 —— 对端恰在「稳定判定之后、赋值之前」提交时, 循环外
        重读会把新版本记成已加载, 与首轮 TOCTOU 同型漏检。
        """
        rows: list[sqlite3.Row] = []
        stable_version = self._watch_data_version()
        for _attempt in range(3):
            pre = self._watch_data_version()
            with self._conn() as conn:
                rows = conn.execute("SELECT * FROM ai_batch_pre_auth").fetchall()
            if self._watch_data_version() == pre:
                stable_version = pre
                break
        rules: dict[str, BatchPreAuthorizationRule] = {}
        for row in rows:
            max_notional = float(row["max_notional"])
            enabled = bool(row["enabled"])
            if enabled and not (math.isfinite(max_notional) and max_notional > 0):
                # F-A10 (2026-08-16): 修复前创建的存量规则 max_notional<=0/NaN
                # 在 match 语义中等价于无限额放行 —— 加载即失效并告警, 防遗留无限额通道。
                enabled = False
                logger.warning(
                    "BatchPreAuth: 存量规则 %s max_notional=%r 非法(<=0/非有限), 加载即失效",
                    row["id"],
                    max_notional,
                )
            rec = BatchPreAuthorizationRule(
                id=row["id"],
                tool_name=row["tool_name"],
                instrument_id=row["instrument_id"],
                side=row["side"],
                max_notional=max_notional,
                ttl_until_ns=int(row["ttl_until_ns"]),
                created_by=row["created_by"],
                created_at_ns=int(row["created_at_ns"]),
                note=row["note"] or "",
                enabled=enabled,
                account_id=str(row["account_id"] or ""),
            )
            rules[rec.id] = rec
        self._rules = rules
        self._data_version = stable_version

    def _reload_if_stale(self) -> None:
        """对端进程写库后本进程内存过期 → 重载. 须在持有 self._lock 时调用."""
        if self._db_path is None:
            return
        if self._watch_data_version() == self._data_version:
            return
        self._load_db()

    def add(self, rule: BatchPreAuthorizationRule) -> BatchPreAuthorizationRule:
        # A-002 + N1: 入库强校验 —— 规则必须指名工具; max_notional 必须 >0 且有限
        # (0/负/NaN 的「无上限」契约已随 F-A10 废除: _load_db 对存量规则加载即失效,
        # 创建口若仍接受, 落库即死规则且每次加载告警刷屏 —— router F-058 同口径)。
        if not rule.tool_name:
            raise ValueError("预授权规则必须指定 tool_name (禁止空通配, A-002)")
        # (AR-05 让位: 独立审计轮的 add() isfinite 校验与 master N1/F-A10 的
        #  "正有限数"校验同根因, 上游更严 —— 0/负/NaN/Inf 全拒, 取上游版本)
        if not (math.isfinite(float(rule.max_notional)) and float(rule.max_notional) > 0):
            raise ValueError(
                f"max_notional 必须为正有限数, 收到 {rule.max_notional!r} "
                "(「无上限」契约已废除, 与 F-058/F-A10 同口径)"
            )
        with self._lock:
            if self._db_path is not None:
                with self._conn() as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO ai_batch_pre_auth("
                        "id,tool_name,instrument_id,side,max_notional,ttl_until_ns,"
                        "created_by,created_at_ns,note,enabled,account_id) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            rule.id,
                            rule.tool_name,
                            rule.instrument_id,
                            rule.side,
                            float(rule.max_notional),
                            int(rule.ttl_until_ns),
                            rule.created_by,
                            int(rule.created_at_ns),
                            rule.note,
                            1 if rule.enabled else 0,
                            rule.account_id,
                        ),
                    )
                # 二轮修复 (F-A03 残留): 自写后仅重读版本存在「对端恰好在本进程
                # commit 与版本读数之间提交」的窗口 —— 会把对端变更(如撤销)记成
                # 已加载。改为整体重载: 内存=落库, 版本按 _load_db 稳定口径记录。
                self._load_db()
            else:
                self._rules[rule.id] = rule
            logger.info(
                "BatchPreAuth: 新增规则 id=%s tool=%s inst=%s side=%s max=%.0f ttl_until=%d",
                rule.id,
                rule.tool_name,
                rule.instrument_id,
                rule.side,
                rule.max_notional,
                rule.ttl_until_ns,
            )
            return rule

    def remove(self, rule_id: str) -> bool:
        with self._lock:
            if self._db_path is not None:
                with self._conn() as conn:
                    cur = conn.execute("DELETE FROM ai_batch_pre_auth WHERE id=?", (rule_id,))
                # 二轮修复 (F-A03 残留): 同 add() —— 自写后整体重载, 消除版本读数窗口。
                self._load_db()
                return bool(cur.rowcount)
            return self._rules.pop(rule_id, None) is not None

    def list(self, *, include_expired: bool = False) -> list[BatchPreAuthorizationRule]:
        now = time.time_ns()
        with self._lock:
            self._reload_if_stale()
            items = list(self._rules.values())
        if not include_expired:
            items = [r for r in items if r.enabled and r.ttl_until_ns >= now]
        return sorted(items, key=lambda r: r.created_at_ns, reverse=True)

    def match(self, tool_name: str, args: dict[str, Any]) -> BatchPreAuthorizationRule | None:
        # (A-003 让路: 跨进程可见性由在途 PR #3436 以 PRAGMA data_version
        #  观察连接交付, 本分支不再双实现; 本方法保持进程内存匹配)
        now = time.time_ns()
        with self._lock:
            self._reload_if_stale()
            rules = list(self._rules.values())
        for rule in rules:
            if rule.match(tool_name, args, now_ns=now):
                return rule
        return None


_store: BatchPreAuthorizationStore | None = None
_store_lock = threading.Lock()


def get_batch_pre_auth_store() -> BatchPreAuthorizationStore:
    """进程级单例. 优先挂 hx_state.db 旁路文件,失败则纯内存."""
    global _store
    with _store_lock:
        if _store is not None:
            return _store
        db_path: Path | None = None
        try:
            from my_trader_pkg.engine.persistence import _resolved_db_path

            root = Path(_resolved_db_path()).parent
            db_path = root / "ai_batch_pre_auth.db"
        except Exception:
            db_path = None
        _store = BatchPreAuthorizationStore(db_path=db_path)
        return _store


def reset_batch_pre_auth_store_for_tests() -> None:
    global _store
    with _store_lock:
        _store = BatchPreAuthorizationStore(db_path=None)


__all__ = [
    "BatchPreAuthorizationRule",
    "BatchPreAuthorizationStore",
    "get_batch_pre_auth_store",
    "reset_batch_pre_auth_store_for_tests",
]
