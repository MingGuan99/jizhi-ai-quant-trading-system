"""Engine 状态快照与恢复

在 Engine 运行期间定期将关键状态持久化到 SQLite，
崩溃重启后自动恢复，减少人工干预.

快照内容：
  - 熔断器状态（OPEN / HALF_OPEN / CLOSED + 计数器）
  - 日内亏损守卫状态（累计亏损 / 是否触发）
  - Engine 仓位守卫状态（各标的持仓 / 限额）
  - 策略运行状态（RUNNING / PAUSED / STOPPED）
  - 算法单状态（进行中的 AlgoOrder）

快照频率：每 30 秒自动快照一次（可配置 MT_SNAPSHOT_INTERVAL_SEC）.
恢复时机：Engine 启动时调用 restore()，在 TradingNode 连接前完成.

接线现状（2026-09-16 引擎核心装配层审计 ES-3 复核）
----------------------------------------------------------------
- **生产在用**：save / load（generation=None 直连形态）——
  engine_assembly.persist_hft_strategy_states / restore_hft_strategy_states
  （key = hft_strategy_state:<id>）与 compliance_report 的只读 load。
- **守卫快照链已接线（v2, 2026-09-07 起）**：run_hft_engine 经
  build_guard_snapshot_entries / wire_guard_entries 注册守卫 provider，
  startup_restore 在启动期委托 restore_all 分级恢复（熔断器键失败拒启），
  SnapshotDaemon 周期 snapshot_all，引擎 finally 补存终态快照；
  compliance_report 改读 guard: 前缀键并按有值置 available=True
  （test_guard_snapshot_wiring_20260907 有钉）。start_periodic 仍零生产
  调用（daemon 替代，保留 API）。
- P1-5 三项修复（snapshot_all 单事务原子写入 / restore_all 代际一致性
  校验 / 损坏快照显式失败）仍有效；G3-1 起 wiring.startup_restore 委托
  restore_all（消灭绕过代际校验的第二恢复路径）。restore_all 返回 False
  须视为 fail-safe 信号（拒绝启动或人工介入），不得当作可忽略的告警。
"""

from __future__ import annotations

import itertools
import json
import logging
import sqlite3
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.errors import PersistenceError
from my_trader_pkg.env_utils import env_int, env_str
from .persistence import _ConnectionPool

logger = logging.getLogger(__name__)

_SNAPSHOT_INTERVAL: int = env_int("MT_SNAPSHOT_INTERVAL_SEC", 30)

# envelope 的元数据键名: 刻意取生僻名避免与业务 payload 撞键.
_META_KEY = "__snapshot_meta__"

# 剪枝保护键: 熔断器键承载不可重建的冷却证据（ES-1 盲审收口）, 永不被剪。
# 同时覆盖旧的全局精确键 ``guard:circuit_breaker`` 与按账户/全局后缀的变体。
_PROTECTED_PREFIX = "guard:circuit_breaker:"
_PROTECTED_EXACT = "guard:circuit_breaker"


def _is_protected_circuit_breaker_key(key: str) -> bool:
    """判断快照键是否承载熔断器状态（含无后缀的旧全局键）。"""
    return key == _PROTECTED_EXACT or key.startswith(_PROTECTED_PREFIX)


# 「无冷却证据」熔断器快照的判定口径（2026-12-04 现场拒启修复）: 只认当前 schema 的
# CLOSED 相位, 且不含任何失败记录或冷却/试探进度。依据（circuit_breaker.py 实读）:
#   - 熔断判定只由滑窗内失败数/失败率驱动; 纯成功记录不能掩盖任何失败, 丢弃它们
#     不会让任何已发生的失败「被洗掉」（失败数阈值判定与全新实例完全相同）;
#   - CLOSED 相位下 set_state 恒把 opened/half_open_entered 时刻置 0,
#     ``half_open_entered_at_age_sec`` 在 OPEN→HALF_OPEN→CLOSED 恢复后不清零但不再
#     参与判定, ``success_count`` 是滑窗成功数的派生值 —— 二者不入口径;
#   - ``last_success_time`` / ``last_failure_time`` 仅供监控展示, 不入口径。
# 其余字段一律要求全新初值; 缺键/类型不符/记录畸形 → 视作有证据（保守）。
_CB_EVIDENCE_FREE_SCHEMA = "circuit_breaker.v1"


def _is_success_only_history(history: Any) -> bool:
    """滑窗历史是否为 list 且每条都是 ``[age, True]``（ok 严格为布尔 True）."""
    if not isinstance(history, list):
        return False
    return all(
        isinstance(entry, list) and len(entry) == 2 and entry[1] is True for entry in history
    )


def _is_evidence_free_circuit_breaker(key: str, data: dict[str, Any]) -> bool:
    """熔断器快照是否不承载冷却证据（CLOSED、滑窗内零失败、无冷却/试探进度）.

    此类快照不恢复（按全新熔断器启动）不会掩盖任何失败或冷却, 不触碰
    「防重启洗熔断」红线。任一条件不满足 → 一律视作有证据（保守）。
    """
    if not _is_protected_circuit_breaker_key(key):
        return False
    return (
        data.get("schema") == _CB_EVIDENCE_FREE_SCHEMA
        and data.get("state") == "CLOSED"
        and _is_success_only_history(data.get("request_history"))
        and "opened_at_age_sec" in data
        and data["opened_at_age_sec"] is None
        and type(data.get("half_open_attempts")) is int
        and data["half_open_attempts"] == 0
        and type(data.get("half_open_successes")) is int
        and data["half_open_successes"] == 0
    )


# 代际序号: wall_ns 在 Windows 上分辨率可低至 ~15.6ms, 同进程内两轮
# snapshot_all 可能落在同一时钟 tick, 故拼接进程内单调序号保证轮间唯一.
_GENERATION_SEQ = itertools.count()


class SnapshotSaveError(PersistenceError):
    """快照保存失败异常."""


class SnapshotLoadError(PersistenceError):
    """快照读取失败异常（DB 层不可读）."""


class SnapshotCorruptError(SnapshotLoadError):
    """快照存在但内容损坏（JSON 解析失败 / envelope 结构非法）.

    P1-5 修复③: 损坏必须与"无快照"严格区分 —— 无快照返回 None 正常跳过,
    损坏必须显式失败并告警, 绝不静默当成功.
    """


def _migrate_snapshot_schema(conn: sqlite3.Connection) -> None:
    """``engine_snapshot.db`` 的 schema bootstrap.

    只有一张通用 KV 表，加 ``IF NOT EXISTS`` 保护，重复执行幂等；
    PRAGMA（journal_mode/synchronous/busy_timeout）由 ``_ConnectionPool._open``
    统一打开，本函数无需重复设置.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS snapshots (
            key TEXT PRIMARY KEY,
            data TEXT NOT NULL,
            updated_at REAL NOT NULL
        )
        """
    )


class EngineSnapshot:
    """Engine 状态快照管理器.

    使用 ``persistence._ConnectionPool`` 提供的"每线程一份连接 + WAL +
    busy_timeout"基础设施.原本的 ``self._db`` 单连接 + ``threading.Lock``
    串行化方案在多线程下会成为瓶颈，并且没有 ``busy_timeout`` 护栏；
    与 ``persistence.py`` 共用同一套连接管理后两者行为一致.
    """

    def __init__(self) -> None:
        snapshot_dir = env_str("MT_SNAPSHOT_DB_DIR", "logs")
        self._db_path = Path(snapshot_dir) / "engine_snapshot.db"
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._pool = _ConnectionPool(self._db_path, migrate_fn=_migrate_snapshot_schema)
        # 提前打开一次以触发 schema bootstrap：构造期失败比首次写入失败更早暴露.
        self._pool.get()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._providers: dict[str, Callable[[], dict[str, Any]]] = {}
        self._restorers: dict[str, Callable[[dict[str, Any]], None]] = {}

    def register_provider(self, key: str, provider: Callable[[], dict[str, Any]]) -> None:
        """注册状态提供者.provider 在快照时被调用，返回当前状态 dict."""
        self._providers[key] = provider

    def register_restorer(self, key: str, restorer: Callable[[dict[str, Any]], None]) -> None:
        """注册状态恢复者.restorer 在恢复时被调用，接收快照 dict."""
        self._restorers[key] = restorer

    @staticmethod
    def _encode(data: dict[str, Any], *, generation: str | None, ts: float) -> str:
        """把业务 payload 包进带代际元数据的 envelope 后序列化."""
        envelope = {_META_KEY: {"generation": generation, "ts": ts}, "data": data}
        # ES-2 (audit 2026-09-16): allow_nan=False —— NaN/Inf 以非标准 JSON 落盘
        # 会静默往返；任何 provider 产出非有限数值时整批放弃（snapshot_all 既有
        # 兜底），不把脏值写进风控状态库。
        return json.dumps(envelope, ensure_ascii=False, default=str, allow_nan=False)

    def _load_envelope_with_token(self, key: str) -> tuple[dict[str, Any], str | None, str] | None:
        """读单 key 快照, 返回 (data, generation, 原文token); 无快照返回 None.

        P1-5 修复③的判别核心: DB 读取失败抛 SnapshotLoadError, 内容损坏
        (JSON 解析失败 / envelope 结构非法 / payload 非 dict)抛
        SnapshotCorruptError —— 两类失败都不允许与"无快照"混同.
        修复前的裸 JSON dict（无 envelope）按无代际兼容读取.
        """
        try:
            row = (
                self._pool.get()
                .execute("SELECT data FROM snapshots WHERE key = ?", (key,))
                .fetchone()
            )
        except Exception as e:
            raise SnapshotLoadError(str(e)) from e
        if row is None:
            return None
        try:
            obj = json.loads(row[0])
        except Exception as e:
            raise SnapshotCorruptError(f"JSON 解析失败: {e}") from e
        if isinstance(obj, dict) and _META_KEY in obj:
            meta = obj[_META_KEY]
            data = obj.get("data")
            if not isinstance(meta, dict) or not isinstance(data, dict):
                raise SnapshotCorruptError("envelope 结构非法")
            generation = meta.get("generation")
            if generation is not None and not isinstance(generation, str):
                raise SnapshotCorruptError(f"generation 字段非法: {generation!r}")
            return data, generation, row[0]
        if not isinstance(obj, dict):
            raise SnapshotCorruptError(f"payload 非 dict: {type(obj).__name__}")
        return obj, None, row[0]

    def _load_envelope(self, key: str) -> tuple[dict[str, Any], str | None] | None:
        envelope = self._load_envelope_with_token(key)
        return None if envelope is None else (envelope[0], envelope[1])

    def load_with_token(self, key: str) -> tuple[dict[str, Any] | None, str | None]:
        """单次读取payload和数据库原文token；缺键才返回(None,None)。

        token是不透明的完整envelope，必须直接传回条件写接口，不能重编码生成。
        JSON/envelope/旧裸payload均复用既有解析与错误分类。
        """
        envelope = self._load_envelope_with_token(key)
        if envelope is None:
            return None, None
        if not isinstance(envelope[2], str):
            raise SnapshotCorruptError("条件快照原文不是TEXT")
        return envelope[0], envelope[2]

    def compare_and_save(
        self, key: str, data: dict[str, Any], *, expected_token: str | None
    ) -> str | None:
        """单SQL原子条件提交；成功返回新token，冲突返回None，I/O错误抛出。

        首次创建只允许键不存在，后继提交比较完整原文，不能仅比较业务日期。
        不改变无条件save或跨守卫snapshot_all的既有契约。
        """
        now = clock.wall_sec()
        payload = self._encode(data, generation=None, ts=now)
        try:
            connection = self._pool.get()
            if expected_token is None:
                cursor = connection.execute(
                    "INSERT INTO snapshots (key,data,updated_at) VALUES (?,?,?) "
                    "ON CONFLICT(key) DO NOTHING",
                    (key, payload, now),
                )
            else:
                cursor = connection.execute(
                    "UPDATE snapshots SET data=?, updated_at=? WHERE key=? AND data=?",
                    (payload, now, key, expected_token),
                )
        except Exception as exc:
            raise SnapshotSaveError(f"conditional snapshot save failed for {key}: {exc}") from exc
        return payload if cursor.rowcount == 1 else None

    def save(self, key: str, data: dict[str, Any]) -> None:
        """保存单个 key 的快照（单条 INSERT 自身原子, 无代际戳）.

        直接 save 的快照 generation=None, 全部为 None 时 restore_all 视作
        同一未版本化代际放行; 与 snapshot_all 写入的带代际快照混存则会被
        拒绝恢复 —— 接线后请统一经 snapshot_all 写入.
        """
        now = clock.wall_sec()
        payload = self._encode(data, generation=None, ts=now)
        try:
            # 池开了 isolation_level=None，每条 INSERT 即一笔事务；并发由
            # WAL + busy_timeout=5000 兜底，无需自管 threading.Lock.
            self._pool.get().execute(
                "INSERT OR REPLACE INTO snapshots VALUES (?,?,?)",
                (key, payload, now),
            )
        except Exception as e:
            # P1-03 修复: 不再静默吞异常, 抛出 SnapshotSaveError 让调用方感知.
            # snapshot_all() 会捕获并记录, 避免快照数据静默丢失.
            raise SnapshotSaveError(f"snapshot save failed for {key}: {e}") from e

    def load(self, key: str) -> dict[str, Any] | None:
        """加载单个 key 的快照（envelope 自动解包, 旧裸格式兼容）.

        无快照返回 None; 内容损坏抛 SnapshotCorruptError（P1-5 修复③）;
        DB 读取失败抛 SnapshotLoadError（R2F-308, 2026-08-17）——不再吞成
        None：DB 不可读与「无快照」是两种不同的世界，吞掉会让接线层
        （engine_snapshot_wiring.startup_restore）把故障当「全新启动」放行，
        反向 P1-5 修复②③的 fail-closed 语义。消费方已全部核对：
        restore_hft_strategy_states / compliance_report 有 except 分支、
        wiring.startup_restore 有 except → False 拒启动。
        """
        try:
            env = self._load_envelope(key)
        except (SnapshotCorruptError, SnapshotLoadError):
            raise
        if env is None:
            return None
        return env[0]

    def snapshot_all(self) -> bool:
        """调用所有已注册的 provider, 在单事务内保存全部快照.

        P1-5 修复①: BEGIN IMMEDIATE 单事务写入, 中途失败由 SQLite 整体
        回滚, 不再留半快照; 同一轮所有 key 共享同一代际（修复②恢复时校验）.
        写失败只记 ERROR 不抛: 本方法跑在定期快照守护线程里, 抛异常会杀死线程.

        第八轮 G3 修复: 返回 bool 表示本轮是否全部成功——旧实现恒返回 None,
        接线层的 snapshot_count/SNAPSHOT_TAKEN 无法区分成败（假成功审计）。
        """
        generation = f"{clock.wall_ns()}-{next(_GENERATION_SEQ)}"
        now = clock.wall_sec()
        payloads: dict[str, str] = {}
        failed: list[str] = []
        for key, provider in self._providers.items():
            try:
                payloads[key] = self._encode(provider(), generation=generation, ts=now)
            except Exception as e:
                failed.append(key)
                logger.warning(f"snapshot_all provider {key} failed: {e}")
        if not payloads:
            return False
        if failed:
            # P1（2026-09-11 实机实证）: **部分 provider 失败时禁止推进代际**。
            # 旧实现只跳过失败键、照写成功键 —— 成功键落**新**代际、失败键停留**旧**
            # 代际，库内即成「混合代际」；下次启动 `restore_all` 见代际不齐即整体拒绝，
            # 熔断器键属 critical → `startup_restore` 返回 False → **引擎拒绝启动**
            # （且拒启后不再写快照, 混合态无法自愈）。代际语义是「全部守卫的同一时刻」:
            # 缺任一键则本批不构成一致时点, 整体放弃不写（与 restore 侧「宁可全部不恢复
            # 也不混用不同时刻的风控状态」同向）。
            logger.error(
                f"snapshot_all 有 {len(failed)} 个 provider 失败, 本批整体放弃不写"
                f"（保代际一致, 防库内混合代际致下次拒启）: failed={sorted(failed)}"
            )
            return False
        conn = self._pool.get()
        in_txn = False
        try:
            conn.execute("BEGIN IMMEDIATE")
            in_txn = True
            for key, payload in payloads.items():
                conn.execute(
                    "INSERT OR REPLACE INTO snapshots VALUES (?,?,?)",
                    (key, payload, now),
                )
            conn.execute("COMMIT")
            in_txn = False
            return True
        except Exception as e:
            if in_txn:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    logger.warning("snapshot_all ROLLBACK 失败（连接可能已损坏）")
            logger.error(f"snapshot_all 事务写入失败, 已整体回滚: {e}")
            return False

    def restore_all(self) -> dict[str, bool]:
        """恢复所有已注册的 restorer.返回 {key: success}.

        P1-5 修复②③:
          - 损坏/不可读的快照返回 False 并以 ERROR 告警, 不再静默当成功;
          - 所有存在的快照必须同代际, 不一致整体拒绝恢复（fail-safe,
            宁可全部不恢复也不混用不同时刻的风控状态）; 损坏的 key 无法
            读出代际, 不参与该校验.
        无快照（None）仍按"全新启动"返回 True 跳过, 维持原契约.

        代际不一致时的唯一豁免（2026-12-04 现场拒启修复）: 「无冷却证据」的熔断器
        快照（见 ``_is_evidence_free_circuit_breaker``）不恢复也不掩盖任何失败或冷却,
        视同无快照 —— 不参与代际校验、不调 restorer（按全新熔断器启动）、结果 True。
        典型现场: 终端在 data-only（无交易 profile → 无熔断器 provider）与接入交易之间
        切换, 剪枝刻意保留的 CLOSED 熔断器旧代际行与其余守卫新代际分叉, 旧实现整体
        拒绝 → 引擎永久拒启且无法自愈。OPEN/HALF_OPEN、滑窗内有任何失败记录或试探
        计数的熔断器不豁免, 照旧整体拒绝（防重启洗熔断红线不变）; 剩余键代际仍不一致
        时同样整体拒绝。
        """
        results: dict[str, bool] = {}
        pending: dict[str, tuple[dict[str, Any], str | None]] = {}
        for key in self._restorers:
            try:
                env = self._load_envelope(key)
            except SnapshotLoadError as e:
                logger.error(f"Engine 快照损坏或不可读, 该 key 拒绝恢复: {key}: {e}")
                results[key] = False
                continue
            if env is None:
                results[key] = True
                continue
            pending[key] = env
        generations = {gen for _, gen in pending.values()}
        if len(generations) > 1:
            neutral = sorted(
                key
                for key, (data, _gen) in pending.items()
                if _is_evidence_free_circuit_breaker(key, data)
            )
            if neutral:
                detail = {key: pending[key][1] for key in neutral}
                logger.warning(
                    "Engine 快照代际不一致, 无冷却证据的熔断器键(CLOSED/零失败)按全新启动"
                    f"处理、不参与代际校验: {detail}"
                )
                for key in neutral:
                    results[key] = True
                    del pending[key]
                generations = {gen for _, gen in pending.values()}
        if len(generations) > 1:
            detail = {key: gen for key, (_, gen) in pending.items()}
            logger.error(f"Engine 快照代际不一致, 整体拒绝恢复: {detail}")
            for key in pending:
                results[key] = False
            return results
        for key, (data, _gen) in pending.items():
            try:
                self._restorers[key](data)
                results[key] = True
                logger.info(f"Engine 快照恢复成功: {key}")
            except Exception as e:
                results[key] = False
                logger.warning(f"Engine 快照恢复失败: {key}: {e}")
        return results

    def start_periodic(self, interval: int | None = None) -> None:
        """启动定期快照线程."""
        if self._thread is not None and self._thread.is_alive():
            return
        sec = interval or _SNAPSHOT_INTERVAL
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.wait(sec):
                self.snapshot_all()

        self._thread = threading.Thread(target=_loop, daemon=True, name="engine-snapshot")
        self._thread.start()
        logger.info(f"Engine 快照线程已启动 (间隔 {sec}s)")

    def stop_periodic(self) -> None:
        """停止定期快照线程."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def list_keys(self) -> list[str]:
        """列出所有已保存的快照 key."""
        rows = self._pool.get().execute("SELECT key FROM snapshots ORDER BY key").fetchall()
        return [r[0] for r in rows]

    def prune_keys_except(self, active_keys: set[str], prefix: str = "guard:") -> int:
        """删除既有 ``prefix`` 键中不在 ``active_keys`` 的行（ES-1, audit 2026-09-16）.

        provider 集合跨运行变化（账户移除/全局熔断器本次未创建）时, 被弃键的
        旧代际行永久残留; 后续运行把该 provider 加回后 restore_all 见代际数 >1
        整体拒绝, 熔断器键随之 False → 引擎拒启且无法自愈。本方法在单写方接线点
        （wiring.startup_restore）于 restore 前剪枝: 被弃键当前无任何 provider、
        永不参与恢复, 删除不损任何消费方。

        **熔断器键除外**（独立盲审 2026-09-16 收口）：``guard:circuit_breaker:*``
        承载 OPEN/HALF_OPEN 冷却证据、状态不可重建, 且其恢复失败是 §1.5c 拒启级
        红线。启动期接线瞬时失败也会令该键缺席当次运行——若同删则「重启洗熔断」
        变体；保留其陈旧行, 重加时维持「整体拒绝」的 fail-closed 语义（安全优先
        于可用性, 与 §1.5c 精神一致）。其余守卫键（日内亏损/持仓/FF/NEG）状态可
        重建, 剪枝只消可用性陷阱、不触碰安全证据。保留下来的熔断器行若「无冷却证据」
        （CLOSED/零失败/无试探进度）, 重加时由 ``restore_all`` 视同无快照, 不再造成永久拒启。
        """
        conn = self._pool.get()
        try:
            rows = conn.execute(
                "SELECT key FROM snapshots WHERE key LIKE ?", (prefix + "%",)
            ).fetchall()
            stale = [
                r[0]
                for r in rows
                if r[0] not in active_keys and not _is_protected_circuit_breaker_key(r[0])
            ]
            protected = [
                r[0]
                for r in rows
                if r[0] not in active_keys and _is_protected_circuit_breaker_key(r[0])
            ]
            if protected:
                logger.warning(
                    "Engine 快照剪枝跳过熔断器键(承载冷却证据, 保留至重加时整体拒绝): %s",
                    sorted(protected),
                )
            if stale:
                conn.executemany("DELETE FROM snapshots WHERE key = ?", [(k,) for k in stale])
                logger.info("Engine 快照剪枝陈旧守卫键 (ES-1): %s", sorted(stale))
            return len(stale)
        except Exception as e:
            # 剪枝失败不阻断恢复（返回 0 = 本轮未剪掉任何键）; 统一在函数尾出口
            # 返回（棘轮 code_debt_fail_open_returns 口径: 不在 except 内裸 return）。
            logger.warning(f"Engine 快照剪枝失败(不阻断恢复): {e}")
            stale = []
        return len(stale)

    def get_snapshot_age(self, key: str) -> float | None:
        """获取快照的年龄（秒）."""
        row = (
            self._pool.get()
            .execute("SELECT updated_at FROM snapshots WHERE key = ?", (key,))
            .fetchone()
        )
        if row is None:
            return None
        return clock.wall_sec() - row[0]


_GLOBAL_SNAPSHOT: EngineSnapshot | None = None
_SNAPSHOT_LOCK = threading.Lock()


def get_engine_snapshot() -> EngineSnapshot:
    """获取全局单例 EngineSnapshot."""
    global _GLOBAL_SNAPSHOT
    if _GLOBAL_SNAPSHOT is None:
        with _SNAPSHOT_LOCK:
            if _GLOBAL_SNAPSHOT is None:
                _GLOBAL_SNAPSHOT = EngineSnapshot()
    return _GLOBAL_SNAPSHOT
