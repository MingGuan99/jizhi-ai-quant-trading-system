"""回测路由共享状态与工具函数.

被 backtest_jobs / backtest_optimization / backtest_analysis / backtest_universes
四个 router 共享. 所有 /api/backtest/* 端点所需的状态、校验、工具集中在此,
避免 router 之间的循环依赖.

本模块定义所有回测路由共享的常量/工具, extras.py 从本模块导入.

本模块消费的 env 键（登记表, R11-A-2）:
  - ``MT_BENCHMARK_DATA_DIR``：基准 JSON 落点覆盖键，见 ``benchmark_data_dir()``。
    **刻意不并入** ``my_trader_pkg.common.runtime_paths.runtime_data_env`` 的注入
    集合（那是 launcher/计划任务 bat 的权威面，扩键即动权威面）；使用方按需显式设置。
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re as _re_compile
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from fastapi import HTTPException

from my_trader_pkg.common.unknown import UNKNOWN, Unknown
from my_trader_pkg.adapters.backtest_reproducibility import (
    compute_query_snapshot_hash,
)

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import (
        BacktestAsyncTaskStateRepo,
        BacktestBaselineRepo,
        BacktestExperimentRepo,
        BacktestJobRepo,
    )

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
except ImportError:
    from my_trader_pkg.engine.persistence import (
        BacktestBaselineRepo,
        BacktestExperimentRepo,
        BacktestJobRepo,
    )

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# 共享正则 / 工具 (从 extras.py 迁移至此, 打破循环依赖)
# ═══════════════════════════════════════════════════════════════

_DATE_RE = _re_compile.compile(r"^\d{4}-\d{2}-\d{2}$")
_STRATEGY_ID_RE = _re_compile.compile(r"^[a-zA-Z0-9_-]{1,64}$")
# D2 防御 (2026-08-06): NT StrategyId 的 Rust 层对空值/非法分段直接 panic
# (crates/model/src/identifiers/strategy_id.rs: name part (before '-') cannot be
# empty), panic 不可被 Python 捕获, 会直接打崩 worker 子进程。字符集正则
# 允许 "-" / "-abc" / "a--b" 这类非法段, 故 IPC 边界再叠一层分段校验。
_STRATEGY_ID_SEGMENT_RE = _re_compile.compile(r"^[a-zA-Z0-9_]+(?:-[a-zA-Z0-9_]+)*$")


def _is_nt_safe_strategy_id(sid: Any) -> bool:
    """strategy_id 是否能安全构造 NT StrategyId (不触发 Rust panic).

    要求: 字符集合规 + 非空 + 每个 '-' 分段都非空 (不允许前导/尾随/连续连字符)。
    """
    return (
        isinstance(sid, str)
        and bool(sid)
        and bool(_STRATEGY_ID_RE.match(sid))
        and bool(_STRATEGY_ID_SEGMENT_RE.match(sid))
    )


_A_STOCK_SYMBOL_RE = _re_compile.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
# 2026-08-04 datadir 改造: job.data_period wire 白名单（与 Engine 侧
# backtest_runner._XT_PERIODS / _backtest_helpers._PERIOD_BAR_SPEC 同语义）.
_XT_PERIODS_WIRE = frozenset({"1m", "5m", "15m", "30m", "60m", "1d", "1w", "1M"})
# instrument_id 校验 (与 extras.py 同语义, 共享模块单一来源; 供 backtest_universes 等
# 拆分路由复用, 避免各路由各自再定义一份)
_INSTRUMENT_ID_RE = _re_compile.compile(
    r"^[A-Za-z0-9_\-]{1,32}\.(SH|SZ|BJ|SSE|SZSE|BJE|CFFEX|DCE|SHFE|CZCE|GFEX)$"
)


# A-06 (2026-09-15): 内存 LRU 驱逐时必须跳过的「活跃/受控」状态集 ——
# RUNNING/PENDING/QUEUED 仍可能在跑, PAUSED/RESUMED 处于暂停-恢复控制窗口,
# 被逐出内存表会让 cancel/pause 端点失去同步控制面 (只剩 DB fallback 兜底)。
_LRU_PROTECTED_STATUSES = frozenset({"PENDING", "QUEUED", "RUNNING", "PAUSED", "RESUMED"})


def _evict_lru_keep_active(
    d: dict[str, Any],
    max_size: int,
    *,
    protected_statuses: frozenset[str] = _LRU_PROTECTED_STATUSES,
    label: str = "",
) -> int:
    """超出 max_size 按插入顺序驱逐最旧的非活跃条目, 活跃条目保留 (仅清内存).

    A-06 修复 (2026-09-15): 旧实现 ``pop(next(iter(d)))`` / 取前 overflow 个 key
    无差别驱逐, RUNNING job 会被逐出控制面 (前端进度/取消按钮失去内存命中,
    walkforward/grid 的 Task 强引用表与 job 表脱钩). 现驱逐时跳过 status 处于
    protected_statuses 的条目; 无 status 字段的条目 (如 result 表) 视为可驱逐.

    全部条目都受保护时保留超容状态并告警 (活跃 job 有限且有超时上限, 不会
    无界增长), 由终态转化后的下一次调用完成收敛.
    """
    if len(d) <= max_size:
        return 0
    overflow = len(d) - max_size
    evicted = 0
    for k in list(d.keys()):
        if evicted >= overflow:
            break
        v = d.get(k)
        status = ""
        if isinstance(v, dict):
            status = str(v.get("status") or "").upper()
        if status and status in protected_statuses:
            continue
        d.pop(k, None)
        evicted += 1
    if evicted < overflow:
        logger.warning(
            "LRU 驱逐保留 %d 个活跃条目未驱逐 (表=%s 容量=%d): 活跃 job 占满容量, 待终态后收敛",
            overflow - evicted,
            label or "<未命名>",
            max_size,
        )
    return evicted


def _trim_lru_with_db(
    d: dict[str, Any], max_size: int, delete_cb: Callable[..., Any] | None = None
) -> None:
    """超出 max_size 按插入顺序删最旧 (仅清内存, 不删 DB).

    HIGH-06 修复 (2026-07-16): 旧实现同步调 ``delete_cb(k)`` 删 DB 行, 把权威 DB 当
    缓存清, 导致 LRU 淘汰的 backtest job 在 DB 里被永久删除, 重启后无法 fallback
    查询. 现仅从内存 dict 淘汰, DB 行保留供 ``BacktestJobRepo.load_result`` /
    ``load_jobs`` 兜底. ``delete_cb`` 参数保留以维持调用方签名兼容, 但不再被调用.

    审计 F2 (2026-09-15): 保持纯 FIFO 语义不变 —— 本 helper 是共享入口
    (_backtest_jobs/_backtest_results/extras._algo_orders 共用), 保护驱逐
    只针对 wf/grid 控制面 (见 _evict_lru_keep_active 的调用方); 在此收敛保护
    语义会静默外扩到算法单/结果表 (其 RUNNING/PAUSED 条目将永不驱逐).
    """
    if len(d) <= max_size:
        return
    overflow = len(d) - max_size
    for k in list(d.keys())[:overflow]:
        d.pop(k, None)


# ═══════════════════════════════════════════════════════════════
# 全局状态
# ═══════════════════════════════════════════════════════════════

_BACKTEST_JOBS_MAX = 200

# 2.2 (2026-08-04): 普通单次回测 job 状态白名单/状态机 —
# PENDING(已提交待执行) → QUEUED(Engine 并发已满, 内存队列排队) → RUNNING →
# DONE / FAILED / CANCELLED. QUEUED 为非终态: ipc_bridge._ingest_backtest 的
# _TERMINAL_STATUSES 不含它 (终态保护语义不被破坏), 且参与去重活跃判定.
_JOB_ACTIVE_STATUSES = frozenset({"PENDING", "QUEUED", "RUNNING"})
_JOB_TERMINAL_STATUSES = frozenset({"DONE", "FAILED", "CANCELLED"})
_JOB_ALL_STATUSES = _JOB_ACTIVE_STATUSES | _JOB_TERMINAL_STATUSES


def _load_initial_backtest_tables() -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """启动期加载回测内存表（I2-016）.

    state DB 不可用时降级为空表: Web 进程不得因回测数据层故障而启动崩溃,
    端点侧已有 BE-02/L-38 内存→DB fallback 兜底冷数据查询.
    """
    try:
        return BacktestJobRepo.load_jobs(), BacktestJobRepo.load_all_results()
    except Exception as e:
        logger.warning(f"启动期加载回测内存表失败, 降级为空表 (端点走 DB fallback 兜底): {e}")
        return {}, {}


def _load_initial_backtest_meta() -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """启动期加载基线/实验分组（I2-016, 与 _load_initial_backtest_tables 同语义）."""
    try:
        return BacktestBaselineRepo.load_all(), BacktestExperimentRepo.load_all()
    except Exception as e:
        logger.warning(f"启动期加载基线/实验分组失败, 降级为空 (写入时 write-through 重建): {e}")
        return {}, {}


_backtest_jobs, _backtest_results = _load_initial_backtest_tables()

# L-27 修复 (2026-07-21): 基线 / 实验分组启动期从 SQLite 加载, 进程重启后不再丢失.
# 内存态仍为权威读路径 (热数据), DB 为冷启动恢复 + write-through 兜底.
# I2-016 (2026-08-16): 启动期加载失败降级为空 (Web 进程不因回测数据层崩溃).
_backtest_baselines, _backtest_experiments = _load_initial_backtest_meta()

# 回测结果分享（内存态）—— 权威定义见本文件底部 L-33 段 (含结构升级与
# _normalize_shared_entry 兼容 helper), 此处不再重复绑定, 避免双定义漂移.

# N-03 (2026-07-21): 基准常量单一来源. 此前定义在 extras.py 而
# backtest_universes.py 裸名引用 → NameError 500; 移入本模块供两个路由共享.
_BENCHMARK_SYMBOLS = frozenset({"hs300", "csi500", "csi1000", "sz50"})

#: 基准数据目录的 env 覆盖键（R11-A-2 登记）。**刻意不并入**
#: ``runtime_paths.runtime_data_env`` 的七键集合 —— 那是 launcher/计划任务 bat 的
#: 注入面权威，扩键即动权威面；本键由使用方按需显式设置，缺省锚 state_root。
BENCHMARK_DATA_DIR_ENV = "MT_BENCHMARK_DATA_DIR"


def benchmark_data_dir() -> Path:
    """基准数据目录（**惰性**解析）：``MT_BENCHMARK_DATA_DIR`` → 缺省用户目录。

    原实现是 import 期常量 ``Path("data/benchmarks")``：① 相对路径继承进程 CWD，
    而计划任务链（schtasks → wscript → bat）从不 cd，CWD 落在 ``C:\\Windows\\System32``；
    ② 发行形态下即便按 CWD 解析也落在只读安装区 ⇒ 读不到、seed 也写不进（R11-A-2）。

    改为函数而非 import 期常量是必需的：测试（``monkeypatch.setenv``）与运行期
    （启动器注入）都可能改变 env，import 期固化会让后设置的键失效。

    覆盖键走 ``env_utils.env_str_raw``（只读进程环境）而非裸 ``os.environ``：
    该键是「显式 env 覆盖」语义（``env_str`` 族的直读白名单），且棘轮
    ``code_debt_env_bypass`` 对 configs 域外裸直读只减不增。
    """
    from my_trader_pkg.env_utils import env_str_raw

    override = env_str_raw(BENCHMARK_DATA_DIR_ENV) or ""
    if override:
        return Path(override)
    try:
        from my_trader_pkg.common.runtime_paths import terminal_state_root

        return terminal_state_root() / "data" / "benchmarks"
    except Exception:
        logger.debug("runtime_paths 不可用, 回落用户主目录", exc_info=True)
        return Path.home() / "jizhi-ai-quant-public" / "data" / "benchmarks"


# Walk-forward / Grid 异步任务状态
_WF_JOBS_MAX = 100
_walkforward_jobs: dict[str, dict[str, Any]] = {}
# H-13 审计修复: 保存 walkforward 异步 Task 强引用, 防 GC 回收导致任务静默丢失
_walkforward_tasks: dict[str, asyncio.Task[None]] = {}
# H-13 审计修复: walkforward 单 job 超时上限 (秒), 防永久 RUNNING
_WF_TIMEOUT_SEC = 60 * 30

_GRID_JOBS_MAX = 50
_grid_jobs: dict[str, dict[str, Any]] = {}
_GRID_MAX_COMBOS = 200  # 单次提交最多 200 组组合, 防滥用
# H-13 审计修复: 保存 grid 异步 Task 强引用, 防 GC 回收导致任务静默丢失
_grid_tasks: dict[str, asyncio.Task[None]] = {}
# H-13 审计修复: grid 单 job 超时上限 (秒), 防永久 RUNNING
_GRID_TIMEOUT_SEC = 60 * 30
# M-21 审计修复: grid 单 job 并发组合限流, 防 200 组合并行打爆 BacktestEngine/线程池
_GRID_CONCURRENCY = 4
_GRID_SEMAPHORE: asyncio.Semaphore | None = None

# WebSocket manager 引用 (用于 walkforward / grid 进度广播)
_ws_manager: Any = None


def init_backtest_deps(ws_manager: Any) -> None:
    """由 app.py lifespan 注入 WebSocketManager."""
    global _ws_manager
    _ws_manager = ws_manager


# BE-02 修复 (2026-07-21): 内存表刷新机制.
# _backtest_jobs / _backtest_results 是 import 期快照, 跨进程写入需要 fallback 机制.
# 本修复提供:
# 1. 定时自动刷新 (TTL 30s)
# 2. 手动强制刷新 API
# 3. DB fallback: 内存表缺失时直接查 DB
# 观察项登记 (2026-08-04 回测运行时审计): 结果内存表每 30s 全量重载 (limit 500,
# 单条可达 MB 级), 历史 job 增长后有内存与读放大压力; 增量刷新 (按 updated_at
# 水位) 为待立项性能优化, 非正确性缺陷。
_MEMORY_TABLE_TTL_SEC = 30.0
_backtest_jobs_refreshed_at: float = 0.0
_backtest_results_refreshed_at: float = 0.0
_REFRESH_LOCK = __import__("threading").Lock()
# D-9 六期 (2026-08-05): TTL refresh 单飞闸门 in-flight 标记.
# 五期异步化后 TTL 到期瞬间 N 个在途请求会各自通过 TTL 判断并行触发全表
# load_jobs + load_all_results(500) 大 JSON (Marcus 评审备案); 置位后仅
# 首个请求执行 refresh, 其余跳过读旧内存表 (最多 30s, 记 debug). 异常路径
# 必须 try/finally 复位, 否则永久 in-flight 卡死后续刷新.
_refresh_jobs_inflight: bool = False
_refresh_results_inflight: bool = False


def refresh_backtest_jobs() -> None:
    """BE-02: 强制从 DB 刷新 _backtest_jobs 内存表.

    必须就地 mutate (clear + update) 而非重新赋值全局变量:
    ``backtest_jobs.py`` / 测试 fixture 等在 import 时通过
    ``from ... import _backtest_jobs`` 拿到了 dict 对象引用, 重新赋值会让这些
    引用指向旧 dict, 导致读路径读到过期数据 (E2E test_get_report_returns_full_payload
    404 就是此 bug). 就地 mutate 保证所有 import-time 引用始终看到最新内容.
    """
    global _backtest_jobs_refreshed_at
    try:
        fresh = BacktestJobRepo.load_jobs()
        with _REFRESH_LOCK:
            _backtest_jobs.clear()
            _backtest_jobs.update(fresh)
            _backtest_jobs_refreshed_at = time.time()
    except Exception as e:
        logger.warning(f"BE-02 refresh_backtest_jobs 失败: {e}")


def refresh_backtest_results() -> None:
    """BE-02: 强制从 DB 刷新 _backtest_results 内存表.

    同 refresh_backtest_jobs, 必须就地 mutate 而非重新赋值, 避免破坏
    import-time 引用.
    """
    global _backtest_results_refreshed_at
    try:
        fresh = BacktestJobRepo.load_all_results()
        with _REFRESH_LOCK:
            _backtest_results.clear()
            _backtest_results.update(fresh)
            _backtest_results_refreshed_at = time.time()
    except Exception as e:
        logger.warning(f"BE-02 refresh_backtest_results 失败: {e}")


def refresh_all_backtest_tables() -> None:
    """BE-02: 强制刷新所有回测内存表."""
    refresh_backtest_jobs()
    refresh_backtest_results()


def _maybe_refresh_backtest_tables() -> None:
    """BE-02: 如距上次刷新超 TTL, 自动从 DB 刷新内存表."""
    now = time.time()
    if now - _backtest_jobs_refreshed_at > _MEMORY_TABLE_TTL_SEC:
        refresh_backtest_jobs()
    if now - _backtest_results_refreshed_at > _MEMORY_TABLE_TTL_SEC:
        refresh_backtest_results()


async def _maybe_refresh_backtest_tables_async() -> None:
    """D-9 五期 (2026-08-05): _maybe_refresh_backtest_tables 的 async 变体.

    TTL 到期时的全表重 I/O (load_jobs + load_all_results(limit=500), 最多
    500 条 100KB-10MB 大 JSON 反序列化) 下沉工作线程执行, 不再冻结调用方
    事件循环 —— D-9 一~四期已消灭所有端点级同步重 I/O, 本链路是唯一残留
    (非 admin owner 校验路径每 30s 可能触发一次全端点冻结).

    评审修复 (2026-08-05, PR #3006): clear+update 必须回到事件循环线程执行.
    旧实现把整个 refresh (含 clear+update) 放进工作线程, 但事件循环侧存在
    对同一 dict 的并发迭代 (POST /run 去重扫描 _backtest_jobs.values() /
    jobs 列表 list(_backtest_jobs.values()) / _owner_allowed_job_ids 三表
    .items()), 重叠窗口会抛 RuntimeError: dictionary changed size during
    iteration 致端点偶发 500. 现仅重 I/O 走 asyncio.to_thread; clear 与
    update 之间无 await, 在事件循环线程上天然原子. _REFRESH_LOCK 仍保留
    (与同步版 refresh 的写方互斥).

    D-9 六期 (2026-08-05): 单飞闸门 —— TTL 到期瞬间 N 个在途请求各自通过
    TTL 判断并行触发全表加载 (load_jobs + load_all_results(500) 大 JSON),
    DB/反序列化压力放大 N 倍. 模块级 in-flight 标记单飞: 置位后仅首个
    请求执行 refresh, 其余跳过本次读旧内存表 (最多旧 30s, 记 debug);
    异常路径 try/finally 复位标记防永久 in-flight. 标记置位/复位均在事件
    循环线程且与 await 无交错, 无需额外锁.
    """
    global _backtest_jobs_refreshed_at, _backtest_results_refreshed_at
    global _refresh_jobs_inflight, _refresh_results_inflight
    now = time.time()
    if now - _backtest_jobs_refreshed_at > _MEMORY_TABLE_TTL_SEC:
        if _refresh_jobs_inflight:
            # 单飞: 已有 refresh 在途, 本次读旧内存表 (最多旧 30s)
            logger.debug("BE-02 refresh_backtest_jobs 单飞跳过 (已有在途刷新)")
        else:
            _refresh_jobs_inflight = True
            try:
                fresh = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            except Exception as e:
                logger.warning(f"BE-02 refresh_backtest_jobs 失败: {e}")
            else:
                with _REFRESH_LOCK:
                    _backtest_jobs.clear()
                    _backtest_jobs.update(fresh)
                    _backtest_jobs_refreshed_at = time.time()
            finally:
                _refresh_jobs_inflight = False
    if now - _backtest_results_refreshed_at > _MEMORY_TABLE_TTL_SEC:
        if _refresh_results_inflight:
            # 单飞: 已有 refresh 在途, 本次读旧内存表 (最多旧 30s)
            logger.debug("BE-02 refresh_backtest_results 单飞跳过 (已有在途刷新)")
        else:
            _refresh_results_inflight = True
            try:
                fresh = await asyncio.to_thread(BacktestJobRepo.load_all_results)
            except Exception as e:
                logger.warning(f"BE-02 refresh_backtest_results 失败: {e}")
            else:
                with _REFRESH_LOCK:
                    _backtest_results.clear()
                    _backtest_results.update(fresh)
                    _backtest_results_refreshed_at = time.time()
            finally:
                _refresh_results_inflight = False


def _validated_backtest_payload(payload: dict[str, Any], job_id: str) -> dict[str, Any]:
    from my_trader_pkg.adapters.backtest_reproducibility import validate_job_manifest

    manifest = payload.get("job_manifest")
    if not isinstance(manifest, dict):
        raise ValueError("backtest job_manifest missing; offline migration required")
    validate_job_manifest(manifest, result=payload)
    if manifest["run_id"] != job_id:
        raise ValueError("backtest manifest identity mismatch")
    return payload


def public_backtest_payload(payload: dict[str, Any], job_id: str) -> dict[str, Any]:
    """校验后生成公开结果，隐藏仅用于旧查询兼容的字段。"""
    validated = _validated_backtest_payload(payload, job_id)
    if "data_snapshot_hash" not in validated:
        return validated
    public = dict(validated)
    public.pop("data_snapshot_hash", None)
    return public


# 存量行降级投影保留的最小字段面（W-FFIX 2026-11-03）：仅身份/状态字段。
# 证据字段（metrics/结果明细）只有通过封套校验才可对外投影，缺封套行不放大。
_DEGRADED_LIST_ROW_FIELDS = (
    "job_id",
    "status",
    "strategy_id",
    "symbol",
    "created_at",
    "finished_at",
    "engine",
    "kind",
    "type",
    "operator",
    "error",
)


def degraded_backtest_row(payload: dict[str, Any], job_id: str) -> dict[str, Any]:
    """缺/坏封套存量行的降级投影：如实可见身份状态，不伪造封套。

    #9960 存储边界 fail-closed 之前落库（或驻留内存表）的历史行没有
    job_manifest。降级语义（fail-closed，不静默不放行）：

    - 不替历史行补造 manifest（缺证据就是缺证据，留给离线迁移）；
    - 不吞行（历史任务按身份字段如实出现在列表里）；
    - 显式标记 ``manifest_status="migration_required"`` 供前端/调用方分辨。
    """
    row = {key: payload[key] for key in _DEGRADED_LIST_ROW_FIELDS if key in payload}
    row.setdefault("job_id", job_id)
    row["job_manifest"] = None
    row["manifest_status"] = "migration_required"
    return row


def public_backtest_list_row(payload: dict[str, Any], job_id: str) -> dict[str, Any]:
    """列表路径 per-row 投影：封套校验不过的存量行降级投影，单行不拖垮整个列表。

    ``public_backtest_payload`` 对缺封套行抛 ``ValueError`` —— 列表端点逐行
    裸调时，一条历史行即可让整个列表 500。本 helper 把失败收敛到该行本身：
    校验通过的行走完整投影，失败行按 :func:`degraded_backtest_row` 降级。
    """
    try:
        return public_backtest_payload(payload, job_id)
    except (ValueError, KeyError, TypeError) as exc:
        logger.warning("backtest 列表行封套校验未过, 降级投影 (job_id=%s): %s", job_id, exc)
        return degraded_backtest_row(payload, job_id)


async def backtest_comparison_evidence(
    results: list[dict[str, Any]], payload: dict[str, Any], *, required: bool = False
) -> dict[str, Any]:
    """比较入口复用领域判据；参数轴须来自真实策略 schema。"""
    from my_trader_pkg.adapters.backtest_reproducibility import comparison_differences

    axes = payload.get("comparison_axes", [])
    if not isinstance(axes, list) or any(not isinstance(axis, str) for axis in axes):
        raise HTTPException(status_code=400, detail="comparison_axes must be a list of paths")
    allowed: set[str] = set()
    if any(axis.startswith("parameters.") for axis in axes):
        from my_trader_pkg.adapters.backtest_runner import get_available_strategies

        entries = await asyncio.to_thread(get_available_strategies)
        schemas = {
            entry["id"]: {
                "parameters." + field["name"]
                for field in (entry.get("schema") or {}).get("fields", [])
                if isinstance(field, dict) and isinstance(field.get("name"), str)
            }
            for entry in entries
        }
        choices = [
            schemas.get((r.get("job_manifest") or {}).get("strategy_id"), set()) for r in results
        ]
        allowed = set.intersection(*choices) if choices else set()
    usage = payload.get("usage", "snapshot_research")
    if usage not in {"snapshot_research", "historical_pit"}:
        raise HTTPException(status_code=400, detail="unknown comparison usage")
    pairs = [
        comparison_differences(
            results[0],
            result,
            comparison_axes=axes,
            allowed_parameter_paths=allowed,
            usage=usage,
        )
        for result in results[1:]
    ]
    evidence = {
        "statistically_comparable": len(results) >= 2
        and all(p["statistically_comparable"] for p in pairs),
        "reasons": list(dict.fromkeys(reason for pair in pairs for reason in pair["reasons"])),
        "pit_warning": any(pair["pit_warning"] for pair in pairs),
        "pairs": pairs,
    }
    if required and not evidence["statistically_comparable"]:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "backtest_results_not_comparable",
                "comparison_differences": evidence,
            },
        )
    return evidence


def get_backtest_job_with_fallback(job_id: str) -> dict[str, Any] | None:
    """BE-02: 查询 backtest job, 内存表缺失时 fallback 到 DB 直接查询.

    解决跨进程写入场景: 子进程回测完成后 job 写入 DB, 但父进程内存表
    _backtest_jobs 仍是旧快照, 导致查询不到.

    评审修复② (2026-08-04): 先查内存再刷新/回退 DB — 旧顺序先
    _maybe_refresh_backtest_tables(), TTL 到期时 refresh 会 clear+update 整表,
    把仅存在于内存尚未落库 (或测试种子) 的 job 直接抹掉, 随后查不到
    误报 UNKNOWN. 与 _get_result_with_db_fallback 同构: 内存命中即权威.
    """
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    _maybe_refresh_backtest_tables()
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    # DB fallback: 加载所有 jobs 并查找
    try:
        jobs = BacktestJobRepo.load_jobs()
        job = jobs.get(job_id)
        if job is not None:
            _backtest_jobs[job_id] = job
            return _validated_backtest_payload(job, job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.debug(f"BE-02 DB fallback get_job({job_id}) 失败: {e}")
    return None


async def get_backtest_job_with_fallback_async(job_id: str) -> dict[str, Any] | None:
    """D-9 五期 (2026-08-05): get_backtest_job_with_fallback 的 async 变体.

    TTL refresh 与 DB fallback 的全表 load_jobs 均下沉工作线程; 内存命中
    即权威的语义与同步版一致.
    """
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    await _maybe_refresh_backtest_tables_async()
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    # DB fallback: 加载所有 jobs 并查找
    try:
        jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        job = jobs.get(job_id)
        if job is not None:
            _backtest_jobs[job_id] = job
            return _validated_backtest_payload(job, job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.debug(f"BE-02 DB fallback get_job({job_id}) 失败: {e}")
    return None


def get_backtest_result_with_fallback(job_id: str) -> dict[str, Any] | None:
    """BE-02: 查询回测结果, 内存表缺失时 fallback 到 DB 直接查询."""
    _maybe_refresh_backtest_tables()
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    # DB fallback
    try:
        result = BacktestJobRepo.load_result(job_id)
        if result is not None:
            _backtest_results[job_id] = result
            return _validated_backtest_payload(result, job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.debug(f"BE-02 DB fallback load_result({job_id}) 失败: {e}")
    return None


async def get_backtest_result_with_fallback_async(job_id: str) -> dict[str, Any] | None:
    """D-9 五期 (2026-08-05): get_backtest_result_with_fallback 的 async 变体.

    前置 TTL refresh (load_all_results 大 JSON 是主成本) 与 DB fallback
    load_result 均下沉工作线程.
    """
    # 内存命中即权威 (对齐评审修复② job 路径口径): 先刷新会把仅内存未落库 (或测试种子) 的 result 抹掉 -> 404。
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    await _maybe_refresh_backtest_tables_async()
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    # DB fallback
    try:
        result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
        if result is not None:
            _backtest_results[job_id] = result
            return _validated_backtest_payload(result, job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.debug(f"BE-02 DB fallback load_result({job_id}) 失败: {e}")
    return None


def upsert_backtest_job_to_memory(job_id: str, job: dict[str, Any]) -> None:
    """BE-02: 写入/更新内存表中的 job 记录 (同时维护 LRU).

    用于跨进程写入后同步内存表, 避免仅依赖 DB 写入导致内存表与 DB 不一致.
    """
    _backtest_jobs[job_id] = job
    _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX)


def upsert_backtest_result_to_memory(job_id: str, result: dict[str, Any]) -> None:
    """BE-02: 写入/更新内存表中的 result 记录."""
    _backtest_results[job_id] = result


# 小 helper: 因为本模块不能依赖 extras 的 re 导入名, 局部复用
# (顶部 ``import re as _re_compile`` 已提供 .compile; 此处仅保留批量派发共享状态)

# 批量回测派发 (供 backtest_schedule 等拆分路由共享; 与 extras.py 拆分前同语义):
# 跟踪在途派发任务防 GC, 并用 Semaphore 限流并发.
_batch_dispatch_tasks: set[asyncio.Task[None]] = set()
_BATCH_DISPATCH_CONCURRENCY = 10


# ═══════════════════════════════════════════════════════════════
# 校验常量
# ═══════════════════════════════════════════════════════════════

_VALID_OMS = {"NETTING", "HEDGING"}
_VALID_ACCT = {"CASH", "MARGIN", "BETTING"}
_VALID_BOOK = {"L1_MBP", "L2_MBP", "L3_MBO"}
_VALID_CCY = {"CNY", "USD", "USDT", "HKD", "EUR", "JPY"}
_VALID_DATA_TYPE = {"bar", "tick", "orderbook_deltas"}
# V2.10: ExecAlgorithm / Optuna 微调字段白名单
# R8 L-9 修复 (2026-07-21): 扩展支持 TWAP/VWAP/POV/ICEBERG,
# 与 extras.py 算法仿真端点 (algo_type ∈ {TWAP,VWAP,ICEBERG,POV}) 对齐.
_VALID_EXEC_ALGOS = {"TWAP", "VWAP", "POV", "ICEBERG"}
_VALID_OPTUNA_SAMPLERS = {"TPE", "RANDOM", "CMAES", "CMA_ES"}
_VALID_OPTUNA_PRUNERS = {"MEDIAN", "HYPERBAND", "SUCCESSIVEHALVING", "SUCCESSIVE_HALVING", "NONE"}

# I1-401/I1-405 (2026-08-17 盲核): 寻优/敏感性指标规范键权威源 —— 双路径 metrics
# 均确定产出的直接键（collect_results 别名表）。
# calmar_ratio 为派生键（annualized_return_pct/max_drawdown_pct），由
# backtest_optimization 白名单单列、打分处经 hyperopt._resolve_objective_value 派生；
# sortino_ratio 仅 NT analyzer 路径条件性产出、无下行波动派生可算，不计入。
_VALID_DIRECT_METRIC_KEYS = frozenset(
    {
        "sharpe_ratio",
        "total_return_pct",
        "max_drawdown_pct",
        "win_rate_pct",
        "profit_factor",
        "annualized_return_pct",
        "annualized_volatility_pct",
    }
)

_VALID_STRATEGIES_MAX = 16  # 单 job 内最多并发策略数


# ═══════════════════════════════════════════════════════════════
# L-30 修复 (2026-07-21): wire schema 结构化校验 helper
# ═══════════════════════════════════════════════════════════════

# 字段类型映射: 用于 _validate_json_body 的 field_specs
# field_specs 形如:
#   {
#     "strategy_id": (str, True, _STRATEGY_ID_RE.match),  # 必填, str, 正则校验
#     "symbol": (str, True, _A_STOCK_SYMBOL_RE.match),
#     "total_days": (int, True, lambda x: 30 <= x <= 3650),  # 必填, int, 范围
#     "n_trials": (int, False, lambda x: 5 <= x <= 200),    # 可选, int, 范围
#     "tags": (list, False, None),                          # 可选, list, 无校验
#     "venue_config": (dict, False, None),                  # 可选, dict, 无校验
#   }
# 每项为 (type, required, validator) 三元组:
#   - type: 期望的 Python 类型 (str/int/float/bool/list/dict)
#   - required: True 表示必填, False 表示可选
#   - validator: 可选的校验函数 (传入值返回 bool) 或 None

# 已知 wire schema 端点: 用于审计覆盖率统计 (L-30)
_VALIDATED_ENDPOINTS_L30: set[str] = set()


async def _validate_json_body(
    req: Any,
    field_specs: dict[str, tuple[type, bool, Any]] | None = None,
    *,
    endpoint_name: str = "",
) -> dict[str, Any]:
    """L-30: wire schema 结构化校验 — 统一 JSON 解析 + 字段类型/必填/范围校验.

    替代散落各端点的 ``body = await req.json(); if not isinstance(body, dict): raise ...``,
    集中处理:
      1. JSON 解析失败 → 400 "请求体 JSON 格式无效"
      2. body 不是 dict → 400 "请求体必须是 JSON 对象"
      3. 按 field_specs 逐字段校验:
         - required 缺失 → 400 "{field} 为必填字段"
         - 类型不匹配 → 400 "{field} must be {type}"
         - validator 返回 False → 400 "{field} 校验失败"

    Args:
        req: fastapi.Request, 调 ``await req.json()``
        field_specs: 字段规范 dict, 见模块级注释; None 表示仅做 JSON+dict 校验
        endpoint_name: 用于审计统计的端点名 (如 "/api/backtest/run")

    Returns:
        解析后的 body dict (调用方直接消费)
    """
    if endpoint_name:
        _VALIDATED_ENDPOINTS_L30.add(endpoint_name)
    try:
        body = await req.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="请求体 JSON 格式无效") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")
    if field_specs is None:
        return body
    for field, (expected_type, required, validator) in field_specs.items():
        if field not in body:
            if required:
                raise HTTPException(status_code=400, detail=f"{field} 为必填字段")
            continue
        val = body[field]
        # bool 是 int 的子类, 单独处理 (避免 True 被接受为 int)
        if expected_type is int and isinstance(val, bool):
            raise HTTPException(status_code=400, detail=f"{field} must be int (got bool)")
        if not isinstance(val, expected_type):
            raise HTTPException(
                status_code=400,
                detail=f"{field} must be {expected_type.__name__} (got {type(val).__name__})",
            )
        if validator is not None:
            try:
                ok = validator(val)
            except Exception as e:
                raise HTTPException(status_code=400, detail=f"{field} 校验异常: {e}") from e
            if not ok:
                raise HTTPException(status_code=400, detail=f"{field} 校验失败 (值: {val!r})")
    return body


# ═══════════════════════════════════════════════════════════════
# Owner 过滤与权限
# ═══════════════════════════════════════════════════════════════


# HIGH-02 修复 (2026-07-16): 提取 owner 校验 helper, 统一应用到所有按 job_id 查询的
# 读路由与列表路由. v1 H-11 仅修 backtest_jobs/backtest_result 两端点, 此前
# walkforward/grid/compare/baseline/report/statistical_tests/overfitting/monte_carlo/
# survivorship/experiments/research_jobs 等 13+ 路由均无 owner 过滤, viewer 可读他人
# 完整回测结果 (equity_curve/trades/策略参数/Optuna 寻优详情). 本 helper 收敛校验逻辑.
def _check_job_owner(job_id: str, user: User) -> None:
    """校验 job 归属: 非 admin 仅能访问 operator==username 的 job, 否则 403.

    查找 _backtest_jobs / _walkforward_jobs / _grid_jobs 任一记录:
      - 存在且 operator != user.username 且非 admin → 403
      - 存在且 operator == user.username → 放行
    若 job_id 不在任何内存表但在 _backtest_results (旧数据无 operator 字段):
      - 非 admin fail-closed 403 (无法证明归属则拒绝)
    admin 一律放行.

    BE-02 修复 (2026-07-21): 使用 get_backtest_job_with_fallback 替代直接
    访问 _backtest_jobs, 支持跨进程 DB fallback.
    """
    if user.is_admin:
        return
    # BE-02: 使用 fallback 查询, 跨进程写入后也能找到
    _maybe_refresh_backtest_tables()
    job = _backtest_jobs.get(job_id) or _walkforward_jobs.get(job_id) or _grid_jobs.get(job_id)
    if job is None:
        # DB fallback: 加载所有 jobs 并查找
        try:
            jobs = BacktestJobRepo.load_jobs()
            job = jobs.get(job_id)
        except Exception:
            job = None
    if job is not None:
        if job.get("operator") != user.username:
            raise HTTPException(status_code=403, detail="无权访问该 job")
        return
    if job_id in _backtest_results:
        raise HTTPException(status_code=403, detail="无权访问该 job")
    # BE-02: DB fallback for results too
    try:
        if BacktestJobRepo.load_result(job_id) is not None:
            raise HTTPException(status_code=403, detail="无权访问该 job")
    except Exception:
        logger.debug("job %r 结果归属查询失败，继续走末尾 fail-closed 403", job_id, exc_info=True)
        pass
    # AUDIT-2026-07-17-R2 BE-16 修复 (对齐 extras.py 版本): 旧实现函数末尾隐式
    # return None (fail-open), 未知 job_id (不在任何内存表也不在 _backtest_results)
    # 直接放行. backtest_share 路由前置无 404 守卫, 直接 _check_job_owner 后生成
    # token — 攻击者循环 POST /api/backtest/share/{任意字符串} 可填满
    # _SHARED_MAX_TOKENS=1000, 把合法用户 token 顶掉. 改 fail-closed: 无法证明
    # 归属一律 403.
    raise HTTPException(status_code=403, detail="无权访问该 job")


async def _check_job_owner_async(job_id: str, user: User) -> None:
    """D-9 五期 (2026-08-05): _check_job_owner 的 async 变体.

    非 admin 路径的 TTL refresh (全表 load_jobs + load_all_results) 与
    DB fallback 读均下沉工作线程; admin 短路/403 fail-closed 语义与同步版
    完全一致 (403 判定仍留在事件循环线程).
    """
    if user.is_admin:
        return
    # BE-02: 使用 fallback 查询, 跨进程写入后也能找到
    await _maybe_refresh_backtest_tables_async()
    job = _backtest_jobs.get(job_id) or _walkforward_jobs.get(job_id) or _grid_jobs.get(job_id)
    if job is None:
        # DB fallback: 加载所有 jobs 并查找
        try:
            jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            job = jobs.get(job_id)
        except Exception:
            job = None
    if job is not None:
        if job.get("operator") != user.username:
            raise HTTPException(status_code=403, detail="无权访问该 job")
        return
    if job_id in _backtest_results:
        raise HTTPException(status_code=403, detail="无权访问该 job")
    # BE-02: DB fallback for results too (与同步版一致: 内层 403 被同块
    # except 吞掉后由末尾 fail-closed 补抛, 净效果相同)
    try:
        if await asyncio.to_thread(BacktestJobRepo.load_result, job_id) is not None:
            raise HTTPException(status_code=403, detail="无权访问该 job")
    except Exception:
        logger.debug("job %r 异步归属查询失败，继续走末尾 fail-closed 403", job_id, exc_info=True)
        pass
    # BE-16: fail-closed, 无法证明归属一律 403
    raise HTTPException(status_code=403, detail="无权访问该 job")


def _filter_jobs_by_owner(jobs: list[dict[str, Any]], user: User) -> list[dict[str, Any]]:
    """列表路由按 operator 过滤: 非 admin 仅返回 operator==username 的 job."""
    if user.is_admin:
        return jobs
    return [j for j in jobs if j.get("operator") == user.username]


# ═══════════════════════════════════════════════════════════════
# 通用校验 helpers
# ═══════════════════════════════════════════════════════════════


def _parse_float_field(
    body: dict[str, Any],
    key: str,
    default: float,
    *,
    min_val: float | None = None,
    max_val: float | None = None,
) -> float:
    """浮点字段解析（I2-005/I2-006）: 非数字/NaN/Inf/越界一律 400.

    替代散落各端点的裸 ``float(body.get(k) or d)`` —— 旧写法对 "abc" 抛 500、
    对 NaN 放行（NaN<0 与 NaN>上限 恒 False, 经 IPC 直达 Engine）。
    """
    raw = body.get(key)
    if raw is None or raw == "":
        return default
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError):
        raise HTTPException(status_code=400, detail=f"{key} must be a number") from None
    if not math.isfinite(val):
        raise HTTPException(status_code=400, detail=f"{key} must be a finite number")
    if min_val is not None and val < min_val:
        raise HTTPException(status_code=400, detail=f"{key} must be >= {min_val}")
    if max_val is not None and val > max_val:
        raise HTTPException(status_code=400, detail=f"{key} must be <= {max_val}")
    return val


def _parse_int_field(
    body: dict[str, Any],
    key: str,
    default: int,
    *,
    min_val: int | None = None,
    max_val: int | None = None,
) -> int:
    """整数字段解析（I2-006/I2-007）: bool 拒绝 (True≠1), 非整数/NaN/越界一律 400."""
    raw = body.get(key)
    if raw is None or raw == "":
        return default
    if isinstance(raw, bool):
        raise HTTPException(status_code=400, detail=f"{key} must be an integer (got bool)")
    try:
        fval = float(raw)
    except (TypeError, ValueError, OverflowError):
        raise HTTPException(status_code=400, detail=f"{key} must be an integer") from None
    if not math.isfinite(fval) or not fval.is_integer():
        raise HTTPException(status_code=400, detail=f"{key} must be an integer")
    val = int(fval)
    if min_val is not None and val < min_val:
        raise HTTPException(status_code=400, detail=f"{key} must be in [{min_val}, {max_val}]")
    if max_val is not None and val > max_val:
        raise HTTPException(status_code=400, detail=f"{key} must be in [{min_val}, {max_val}]")
    return val


def _validate_exec_algorithms(v: Any) -> list[str]:
    """V2.10.2: 校验 exec_algorithms 数组."""
    if v is None or v == []:
        return []
    if not isinstance(v, list) or len(v) > 8:
        raise HTTPException(status_code=400, detail="exec_algorithms must be a list (max 8)")
    out = []
    for item in v:
        s = str(item).upper()
        if s not in _VALID_EXEC_ALGOS:
            raise HTTPException(
                status_code=400,
                detail=f"unknown exec_algorithm: {item!r} (supported: {sorted(_VALID_EXEC_ALGOS)})",
            )
        out.append(s)
    return out


def _validate_per_venue_configs(v: Any) -> dict[str, dict[str, Any]]:
    """V2.10.1: 校验 per_venue_configs (每 venue 独立 account_type / starting_balance ...)."""
    if v is None or v == {}:
        return {}
    if not isinstance(v, dict):
        raise HTTPException(status_code=400, detail="per_venue_configs must be a dict")
    out: dict[str, dict[str, Any]] = {}
    for venue, cfg in v.items():
        if not isinstance(venue, str) or len(venue) > 20:
            raise HTTPException(status_code=400, detail=f"venue key invalid: {venue!r}")
        out[venue.upper()] = _validate_venue_config(cfg)
    return out


def _validate_sizing(method: Any, params: Any) -> tuple[str | None, dict[str, float]]:
    """GAP-08：校验仓位方法，保持 API 与 Engine 单一口径。"""
    if method in (None, ""):
        if params not in (None, {}, ""):
            raise HTTPException(status_code=400, detail="sizing_params requires sizing_method")
        return None, {}
    from my_trader_pkg.adapters.backtest_sizing import SUPPORTED_SIZING_METHODS

    name = str(method).strip().lower()
    if name not in SUPPORTED_SIZING_METHODS:
        raise HTTPException(status_code=400, detail=f"unsupported sizing_method: {method!r}")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        raise HTTPException(status_code=400, detail="sizing_params must be a dict")
    if len(params) > 12:
        raise HTTPException(status_code=400, detail="sizing_params too many fields (max 12)")
    out: dict[str, float] = {}
    for key, value in params.items():
        if not isinstance(key, str) or not key or len(key) > 40:
            raise HTTPException(status_code=400, detail=f"invalid sizing_params key: {key!r}")
        if isinstance(value, bool):
            raise HTTPException(
                status_code=400, detail=f"sizing_params.{key} must be a finite number"
            )
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise HTTPException(
                status_code=400, detail=f"sizing_params.{key} must be a finite number"
            ) from exc
        if not math.isfinite(number):
            raise HTTPException(
                status_code=400, detail=f"sizing_params.{key} must be a finite number"
            )
        out[key] = number
    return name, out


def _validate_extra_venues(value: Any) -> list[dict[str, Any]]:
    """GAP-08：额外 venue 必须有稳定名称，不能再接受无名数组。"""
    if value in (None, [], ""):
        return []
    if not isinstance(value, list) or len(value) > 8:
        raise HTTPException(status_code=400, detail="extra_venues must be a list (max 8)")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, dict):
            raise HTTPException(status_code=400, detail="extra_venues items must be objects")
        name = str(item.get("name") or item.get("venue") or "").strip().upper()
        if not name or not _re_compile.fullmatch(r"[A-Z][A-Z0-9_]{1,19}", name):
            raise HTTPException(
                status_code=400, detail="extra_venues item requires name [A-Z][A-Z0-9_]{1,19}"
            )
        if name in seen:
            raise HTTPException(status_code=400, detail=f"duplicate extra venue: {name}")
        seen.add(name)
        cfg = _validate_venue_config(item)
        cfg["name"] = name
        instrument_ids = item.get("instrument_ids", [])
        if instrument_ids is None:
            instrument_ids = []
        if not isinstance(instrument_ids, list) or any(
            not isinstance(x, str) or not x for x in instrument_ids
        ):
            raise HTTPException(
                status_code=400, detail=f"extra_venues[{name}].instrument_ids must be string list"
            )
        cfg["instrument_ids"] = [str(x) for x in instrument_ids]
        out.append(cfg)
    return out


def _validate_venue_config(vc: Any) -> dict[str, Any]:
    """V2.8: 校验/规范化前端传来的高级 venue 配置, 异常抛 HTTPException(400)."""
    if vc is None:
        return {}
    if not isinstance(vc, dict):
        raise HTTPException(status_code=400, detail="venue_config must be a dict")
    out: dict[str, Any] = {}
    if "oms_type" in vc:
        v = str(vc["oms_type"]).upper()
        if v not in _VALID_OMS:
            raise HTTPException(
                status_code=400, detail=f"oms_type must be one of {sorted(_VALID_OMS)}"
            )
        out["oms_type"] = v
    if "account_type" in vc:
        v = str(vc["account_type"]).upper()
        if v not in _VALID_ACCT:
            raise HTTPException(
                status_code=400, detail=f"account_type must be one of {sorted(_VALID_ACCT)}"
            )
        out["account_type"] = v
    if "book_type" in vc:
        v = str(vc["book_type"]).upper()
        if v not in _VALID_BOOK:
            raise HTTPException(
                status_code=400, detail=f"book_type must be one of {sorted(_VALID_BOOK)}"
            )
        out["book_type"] = v
    if "currency" in vc and "base_currency" not in vc:
        vc = {**vc, "base_currency": vc["currency"]}
    if "base_currency" in vc:
        v = str(vc["base_currency"]).upper()
        if v not in _VALID_CCY:
            raise HTTPException(
                status_code=400, detail=f"base_currency must be one of {sorted(_VALID_CCY)}"
            )
        out["base_currency"] = v
    if "starting_balance" in vc:
        try:
            b = float(vc["starting_balance"])
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(status_code=400, detail="starting_balance must be a number") from e
        # I2-005: NaN 对 <0/>上限 恒 False, 必须显式 isfinite 拦截
        if not math.isfinite(b) or b < 0 or b > 1e12:
            raise HTTPException(
                status_code=400, detail="starting_balance must be finite and in [0, 1e12]"
            )
        out["starting_balance"] = b
    if "default_leverage" in vc:
        try:
            lv = float(vc["default_leverage"])
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(status_code=400, detail="default_leverage must be a number") from e
        # I2-005: 同 starting_balance, NaN 逃逸拦截
        if not math.isfinite(lv) or lv < 1.0 or lv > 200.0:
            raise HTTPException(
                status_code=400, detail="default_leverage must be finite and in [1, 200]"
            )
        out["default_leverage"] = lv
    # H-F1 修复 (2026-08-15): 三费率键进白名单 —— 此前在 web 提交层即被剥离,
    # 前端 StepAdvanced 发送的 commission_rate/slippage/stamp_tax 永远到不了
    # runner 端消费 (回测默认零滑点/基准零费)。量级: 小数费率 (0.00025 = 2.5bps),
    # 与前端 buildVenueConfig 默认值同域, 上界 0.01 (100bps) 防误传百分比。
    for k in ("commission_rate", "slippage", "stamp_tax"):
        if k in vc:
            try:
                rate = float(vc[k])
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail=f"{k} must be a number") from e
            # F-006 (盲审 2026-08-15): 拒绝 NaN/Inf —— float("nan") 可绕过区间比较
            # (nan 与任何数比较均 False), 会把滑点概率污染成封顶 1.0
            if not math.isfinite(rate) or rate < 0 or rate > 0.01:
                raise HTTPException(status_code=400, detail=f"{k} must be in [0, 0.01]")
            out[k] = rate
    for k in ("bar_execution", "trade_execution", "reject_stop_orders"):
        if k in vc:
            out[k] = bool(vc[k])
    return out


def _validate_fill_model(fm: Any) -> dict[str, Any] | None:
    """V2.8: 校验 fill_model 配置 (prob_fill_on_limit / prob_slippage / random_seed)."""
    if fm is None:
        return None
    if not isinstance(fm, dict):
        raise HTTPException(status_code=400, detail="fill_model must be a dict")
    out: dict[str, Any] = {}
    for key in ("prob_fill_on_limit", "prob_slippage"):
        if key in fm:
            try:
                v = float(fm[key])
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail=f"{key} must be a number") from e
            # I2-005: NaN 对 <0/>1 恒 False, 必须显式 isfinite 拦截
            if not math.isfinite(v) or v < 0.0 or v > 1.0:
                raise HTTPException(status_code=400, detail=f"{key} must be finite and in [0, 1]")
            out[key] = v
    if "random_seed" in fm and fm["random_seed"] is not None:
        try:
            out["random_seed"] = int(fm["random_seed"])
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(status_code=400, detail="random_seed must be an integer") from e
    return out or None


# D-8 follow-up (2026-08-05): 递归过滤的最大深度防御.
# 超过该深度的嵌套结构原样保留 (不崩不递归), 防恶意/异常深嵌套输入
# 造成 RecursionError 或 CPU 放大; 正常策略参数嵌套远不会达到该深度.
_STRIP_PARAMS_MAX_DEPTH = 20


def _strip_empty_string_params(params: Any) -> dict[str, Any]:
    """D-8 修复 (2026-08-04): 过滤 parameters 中 strip 后为空字符串的键.

    向导草稿表单会把所有未填写的参数以空字符串原样提交, 绕过 Engine 侧
    默认值填充直达策略校验 → ValueError("entry_type must be one of {...}, got ''")
    → ENGINE_CRASH (E2E 实测完整 traceback 在案). Web 入口统一收口:
    值为字符串且 strip 后为空的键视为"用户未填写"直接丢弃, 交给 Engine
    默认值填充; 非字符串值 (数字/布尔/None) 与非空字符串原样保留
    (不得误杀 0 / False 等 falsy 合法值).

    D-8 follow-up (2026-08-05): 递归处理嵌套 dict / list —— 嵌套结构中的
    空串同样视为"用户未填写" (dict 内丢弃该键, list 内剔除该元素), 其余
    口径不变; 深度超过 _STRIP_PARAMS_MAX_DEPTH 的子树原样保留 (防御性).
    """
    if not isinstance(params, dict):
        return params
    return _strip_empty_string_node(params, depth=1)


def _strip_empty_string_node(node: Any, depth: int) -> Any:
    """递归过滤空串 (见 _strip_empty_string_params 口径); 超深度子树原样返回."""
    if depth > _STRIP_PARAMS_MAX_DEPTH:
        return node
    if isinstance(node, dict):
        out: dict[Any, Any] = {}
        for k, v in node.items():
            if isinstance(v, str) and not v.strip():
                continue
            out[k] = _strip_empty_string_node(v, depth + 1)
        return out
    if isinstance(node, list):
        filtered = []
        for item in node:
            if isinstance(item, str) and not item.strip():
                continue
            filtered.append(_strip_empty_string_node(item, depth + 1))
        return filtered
    return node


def _validate_strategies(s: Any) -> list[dict[str, Any]] | None:
    """V2.9.1: 校验多策略并发数组. None / 空列表 → 返回 None 让 runner 走旧路径."""
    if s is None:
        return None
    if not isinstance(s, list):
        raise HTTPException(status_code=400, detail="strategies must be a list")
    if len(s) == 0:
        return None
    if len(s) > _VALID_STRATEGIES_MAX:
        raise HTTPException(
            status_code=400, detail=f"strategies 数量超过上限 {_VALID_STRATEGIES_MAX}"
        )
    out: list[dict[str, Any]] = []
    for idx, raw in enumerate(s):
        if not isinstance(raw, dict):
            raise HTTPException(status_code=400, detail=f"strategies[{idx}] must be a dict")
        sid = str(raw.get("strategy_id") or "").strip()
        if not sid or len(sid) > 64:
            raise HTTPException(
                status_code=400, detail=f"strategies[{idx}].strategy_id required (max 64)"
            )
        inst = str(raw.get("instrument_id") or raw.get("symbol") or "").strip()
        if not inst or len(inst) > 40 or not all(c.isalnum() or c in ".-_" for c in inst):
            raise HTTPException(
                status_code=400, detail=f"strategies[{idx}].instrument_id invalid: {inst!r}"
            )
        params = raw.get("parameters") or {}
        if not isinstance(params, dict):
            raise HTTPException(
                status_code=400, detail=f"strategies[{idx}].parameters must be a dict"
            )
        # D-8 修复 (2026-08-04): 多策略路径同样过滤空串参数, 与 /run 主路径口径一致
        params = _strip_empty_string_params(params)
        if len(params) > 50:
            raise HTTPException(
                status_code=400, detail=f"strategies[{idx}].parameters 太多 (max 50)"
            )
        out.append({"strategy_id": sid, "instrument_id": inst, "parameters": params})
    return out


def _validate_latency_model(lm: Any) -> dict[str, Any] | None:
    """V2.8: 校验 latency_model 配置 (毫秒/纳秒)."""
    if lm is None:
        return None
    if not isinstance(lm, dict):
        raise HTTPException(status_code=400, detail="latency_model must be a dict")
    out: dict[str, Any] = {}
    for ns_key, ms_key in (
        ("base_latency_nanos", "base_latency_ms"),
        ("insert_latency_nanos", "insert_latency_ms"),
        ("update_latency_nanos", "update_latency_ms"),
        ("cancel_latency_nanos", "cancel_latency_ms"),
    ):
        if ns_key in lm:
            try:
                v = int(lm[ns_key])
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail=f"{ns_key} must be int (ns)") from e
            if v < 0 or v > 60 * 60 * 1_000_000_000:
                raise HTTPException(status_code=400, detail=f"{ns_key} out of range [0, 1h]")
            out[ns_key] = v
        elif ms_key in lm:
            try:
                v_ms = float(lm[ms_key])
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail=f"{ms_key} must be number (ms)") from e
            # B7a-01 (2026-10-24): 补 isfinite —— NaN 对 < / > 比较均 False 会
            # 直通落 job 直达 Engine, 与 fill_model/venue_config 的 isfinite
            # 口径对齐 (I2-005/F-006 同族)。
            if not math.isfinite(v_ms) or v_ms < 0 or v_ms > 60 * 60 * 1000:
                raise HTTPException(status_code=400, detail=f"{ms_key} out of range [0, 1h]")
            out[ms_key] = v_ms
    return out or None


def _generate_job_id() -> str:
    return str(uuid.uuid4())[:12]


def _reject_unwired_advanced_options(
    payload: Any, *, endpoint: str, supported: frozenset[str] = frozenset()
) -> None:
    """拒绝尚未接通 Engine 的高级回测参数，避免静默丢弃。

    未知字段仍必须明确返回 400；GAP-08 四类已接线字段由端点白名单放行，
    其余端点继续 fail-closed。``per_venue_configs`` 是兼容的正式字段。

    ``supported``：按端点白名单放行已完成 Engine 装配的高级键；未列出的端点
    （例如只做数据可用性检查的 precheck）继续拒绝，宁可 400，也不静默忽略。
    """
    if not isinstance(payload, dict):
        return
    unsupported = {
        "conditional_orders": "conditional order simulation",
        "sizing_method": "position sizing",
        "sizing_params": "position sizing",
        "extra_venues": "extra venue mapping",
    }
    for _key in supported:
        unsupported.pop(_key, None)
    attempted = [
        f"{key} ({label})"
        for key, label in unsupported.items()
        if key in payload and payload[key] not in (None, "", [], {})
    ]
    if attempted:
        raise HTTPException(
            status_code=400,
            detail=(
                f"{endpoint} 暂不支持高级回测参数: {', '.join(attempted)}；"
                "参数尚未接入 NautilusTrader Engine，已拒绝以避免静默忽略"
            ),
        )


# GAP-08（第三轮）：高级字段能力快照必须与实际 Engine 装配保持一致。
_BACKTEST_ADVANCED_CAPABILITIES: tuple[dict[str, Any], ...] = (
    {
        "field": "conditional_orders",
        "status": "available",
        "reason": "wired_to_nt_backtest_conditional_binder",
        "engine_mapping": "conditional.backtest_conditional_binder",
        "required_evidence": ["order_trigger", "fill", "position", "report"],
    },
    {
        "field": "sizing_method",
        "status": "available",
        "reason": "wired_to_strategy_position_sizing",
        "engine_mapping": "my_trader_pkg.adapters.backtest_sizing",
        "required_evidence": ["order_quantity", "position", "report"],
    },
    {
        "field": "sizing_params",
        "status": "available",
        "reason": "wired_to_strategy_position_sizing",
        "engine_mapping": "my_trader_pkg.adapters.backtest_sizing",
        "required_evidence": ["order_quantity", "position", "report"],
    },
    {
        "field": "extra_venues",
        "status": "available",
        "reason": "wired_to_nt_backtest_venue_mapping",
        "engine_mapping": "BacktestEngine.add_venue",
        "required_evidence": ["venue_account", "fill", "fees", "report"],
    },
)


def backtest_advanced_capability_snapshot() -> dict[str, Any]:
    return {
        "schema_version": "backtest-advanced-capability.v2",
        "engine": "NautilusTrader.BacktestEngine",
        "fail_closed": True,
        # 单次、批量、网格、walk-forward 均逐 trial 装配到 NT；只读 precheck
        # 仍然拒绝这些字段，因为它不会启动 BacktestEngine，不能声称已消费。
        "wired_endpoints": [
            "/api/backtest/run",
            "/api/backtest/batch",
            "/api/backtest/grid",
            "/api/backtest/walkforward",
        ],
        "fields": [dict(item) for item in _BACKTEST_ADVANCED_CAPABILITIES],
        # R6-10（2026-09-21 第六轮缺口）：wired_fields 从运行白名单 _SUPPORTED_ADVANCED_RUN
        # 派生（单一事实源）。此前硬编码 6 项（含 per_venue_configs/exec_algorithms），
        # 而运行闸只接通 4 项（R3-04/GAP-08 实接 conditional_orders/sizing_method/
        # sizing_params/extra_venues）——快照过度声称未接通字段，前端无从感知口径差。
        "wired_fields": sorted(_SUPPORTED_ADVANCED_RUN),
    }


#: R2-08/T04：已接通高级字段的端点白名单。
_SUPPORTED_ADVANCED_RUN = frozenset(
    {
        "conditional_orders",
        "sizing_method",
        "sizing_params",
        "extra_venues",
    }
)


def validate_conditional_orders(payload: Any, *, symbol: str) -> list[dict[str, Any]] | None:
    """提交期条件单校验；Engine 侧会以同一纯函数再次解析。"""
    from my_trader_pkg.conditional.backtest_conditional_plan import (
        ConditionalOrderRejection,
        parse_conditional_orders,
    )

    raw = payload.get("conditional_orders") if isinstance(payload, dict) else None
    try:
        plan = parse_conditional_orders(raw, symbol=symbol)
    except ConditionalOrderRejection as e:
        raise HTTPException(status_code=400, detail=f"{e.code}: {e.detail}") from e
    if not plan:
        return None
    return raw if isinstance(raw, list) else None


def _validate_backtest_run_payload(job: dict[str, Any]) -> None:
    """M-16 审计修复: CMD_BACKTEST_RUN wire schema 校验.

    在转发给 Engine 前对 job dict 做结构化校验, 防止畸形 payload 经 IPC
    进入 backtest_runner 触发难以溯源的 KeyError / TypeError. 与前端表单
    校验互补 —— 前端易绕过, IPC 边界是最后一道防线.
    """
    if not isinstance(job, dict):
        raise HTTPException(status_code=400, detail="backtest job must be a dict")
    required_str = ("job_id", "strategy_id", "symbol", "start_date", "end_date")
    for k in required_str:
        v = job.get(k)
        if not isinstance(v, str) or not v:
            raise HTTPException(status_code=400, detail=f"job.{k} must be non-empty str")
    # P0 NT 回测身份收口：运行态必须携带专属查询口径指纹。旧
    # 历史查询指纹只允许只读归档读取，不能作为 IPC 运行字段回退。
    query_hash = job.get("query_snapshot_hash")
    if (
        not isinstance(query_hash, str)
        or len(query_hash) != 16
        or any(ch not in "0123456789abcdef" for ch in query_hash)
    ):
        raise HTTPException(
            status_code=400,
            detail="job.query_snapshot_hash must be a 16-character lowercase hex string",
        )
    if not _STRATEGY_ID_RE.match(job["strategy_id"]):
        raise HTTPException(status_code=400, detail="job.strategy_id wire schema 不合规")
    # D2 防御 (2026-08-06): 分段级校验 — 非法段 (空/前导/尾随/连续连字符) 会让
    # NT Rust 侧 StrategyId 构造直接 panic 打崩 worker 子进程, 必须在 IPC 边界
    # 以 422 明确拒绝。
    if not _is_nt_safe_strategy_id(job["strategy_id"]):
        raise HTTPException(
            status_code=422,
            detail=(
                f"job.strategy_id 含非法分段 (不得为空/以连字符开头结尾/含连续连字符): "
                f"{job['strategy_id']!r}"
            ),
        )
    # D2 防御: strategies[] 多策略数组 — 逐项检查非空与 strategy_id 分段合规
    # (向导空表单可能携带空项/空 strategy_id, 同样会在 Engine 侧 panic)。
    _strats = job.get("strategies")
    if _strats is not None:
        if not isinstance(_strats, list):
            raise HTTPException(status_code=422, detail="job.strategies must be a list or null")
        for _i, _item in enumerate(_strats):
            if not isinstance(_item, dict) or not _item:
                raise HTTPException(status_code=422, detail=f"job.strategies[{_i}] 不得为空项")
            _sid = str(_item.get("strategy_id") or "").strip()
            if not _is_nt_safe_strategy_id(_sid):
                raise HTTPException(
                    status_code=422,
                    detail=(
                        f"job.strategies[{_i}].strategy_id 为空或含非法分段 "
                        f"(不得为空/以连字符开头结尾/含连续连字符): {_sid!r}"
                    ),
                )
            # B7a-02 (J4 batch7a): wire 层 instrument_id 格式兜底 —— 提供时须为
            # 合法 A 股代码; 缺省/空串放行（向后兼容引擎侧缺省路由）。
            _iid = str(_item.get("instrument_id") or "").strip()
            if _iid and not _A_STOCK_SYMBOL_RE.match(_iid):
                raise HTTPException(
                    status_code=400,
                    detail=f"job.strategies[{_i}].instrument_id 不合规 (应形如 600000.SH): {_iid!r}",
                )
    if not _A_STOCK_SYMBOL_RE.match(job["symbol"]):
        raise HTTPException(status_code=400, detail="job.symbol wire schema 不合规")
    # B7a-02 (J4 batch7a): wire 层日期格式与先后顺序兜底 —— run/batch 入口各自
    # 校验, 但 analysis 敏感性复制路径与未来调用方统一收敛在此（最后防线）。
    for _k in ("start_date", "end_date"):
        if not _DATE_RE.match(job[_k]):
            raise HTTPException(status_code=400, detail=f"job.{_k} 须为 YYYY-MM-DD")
    if job["end_date"] < job["start_date"]:
        raise HTTPException(status_code=400, detail="job.end_date 不得早于 job.start_date")
    ic = job.get("initial_capital")
    if not isinstance(ic, (int, float)) or isinstance(ic, bool):
        raise HTTPException(status_code=400, detail="job.initial_capital must be number")
    # B7a-02: NaN/Inf 经 isinstance 放行（req.json() 接受 NaN 字面量, 非有限值
    # 对区间比较恒 False）→ 直达 Engine 初始资金; 与 venue_config 的 isfinite
    # 口径（I2-005/F-006 同族）对齐。
    if not math.isfinite(float(ic)):
        raise HTTPException(status_code=400, detail="job.initial_capital must be finite")
    if not isinstance(job.get("parameters"), dict):
        raise HTTPException(status_code=400, detail="job.parameters must be dict")
    # 2026-08-04 datadir 改造: data_period 可选白名单校验（xtdata 周期串）;
    # 缺省/None 透传, Engine 侧维持 legacy 行为.
    dp = job.get("data_period")
    if dp is not None and (not isinstance(dp, str) or dp not in _XT_PERIODS_WIRE):
        raise HTTPException(
            status_code=400,
            detail="job.data_period 取值不合规 (可选: 1m/5m/15m/30m/60m/1d/1w/1M)",
        )


# ═══════════════════════════════════════════════════════════════
# research_worker 异步任务查询 (P0-04 2026-11-03 随 qlib 回测泳道退役删除:
# _RESEARCH_JOB_TYPES / _load_research_jobs 及其唯一消费者 research_jobs 端点.
# 存量 engine='qlib' 行的只读兼容由 BacktestJobRepo 层保留, 不再单独呈现.)
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# AI 解读回测报告 helpers
# ═══════════════════════════════════════════════════════════════


def _summarize_equity_curve(curve: list[dict[str, Any]], n_bins: int = 20) -> list[dict[str, Any]]:
    """把可能数千点的 equity_curve 抽样为 n_bins 个均匀分布点, 控制 prompt 长度."""
    if not curve:
        return []
    if len(curve) <= n_bins:
        return [
            {"time": p.get("time", 0), "value": round(float(p.get("value", 0)), 2)} for p in curve
        ]
    step = len(curve) / n_bins
    out = []
    for i in range(n_bins):
        idx = min(len(curve) - 1, int(i * step))
        p = curve[idx]
        out.append({"time": p.get("time", 0), "value": round(float(p.get("value", 0)), 2)})
    last = curve[-1]
    out.append({"time": last.get("time", 0), "value": round(float(last.get("value", 0)), 2)})
    return out


_STRATEGY_COMMIT_SHA_CACHE: str | None = None


def compute_strategy_commit_sha() -> str:
    """获取当前仓库的 git commit hash (用于回测版本绑定).

    返回 40 字符 hex commit hash; 无 git 环境或调用失败回退为 "unknown".
    进程内缓存, 避免每次创建 job 都 spawn 子进程.
    """
    global _STRATEGY_COMMIT_SHA_CACHE
    if _STRATEGY_COMMIT_SHA_CACHE is not None:
        return _STRATEGY_COMMIT_SHA_CACHE
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        sha = result.stdout.strip()
        if result.returncode == 0 and sha and all(c in "0123456789abcdef" for c in sha.lower()):
            _STRATEGY_COMMIT_SHA_CACHE = sha
            return sha
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        logger.debug("git rev-parse HEAD 取提交号失败，本次按 unknown 返回且不缓存", exc_info=True)
        pass
    # I2-019 (2026-08-16): 失败不缓存 —— 旧实现把 "unknown" 永久缓存, 进程内
    # git 环境恢复 (如 PATH 修复) 后仍不再重试. 只缓存成功值, 失败每次重试.
    return "unknown"


async def compute_strategy_commit_sha_async() -> str:
    """B7a-05 (J4 batch7a): git 探针的 async 包装 —— 首次调用同步 spawn
    ``git rev-parse``（timeout=2.0）会阻塞事件循环（失败不缓存时每次提交都
    阻塞, I2-019 语义），下沉线程池执行; 缓存命中路径零开销直达。"""
    return await asyncio.to_thread(compute_strategy_commit_sha)


def snapshot_fingerprint_fields(
    payload: dict[str, Any] | None,
    *,
    fallback: dict[str, Any] | None = None,
) -> dict[str, str | None]:
    """返回公开 API 使用的三类快照指纹。

    ``data_snapshot_hash`` 只兼容旧持久化任务，并且仅按查询口径解释；
    新链路统一公开 ``query_snapshot_hash``、``content_snapshot_hash`` 和
    ``manifest_hash``。兼容回退集中在这里，避免各消费者重新解释旧字段。
    """
    source: dict[str, Any] = {}
    if isinstance(fallback, dict):
        source.update(fallback)
    if isinstance(payload, dict):
        source.update(payload)
    return {
        "query_snapshot_hash": source.get("query_snapshot_hash")
        or source.get("data_snapshot_hash"),
        "content_snapshot_hash": source.get("content_snapshot_hash"),
        "manifest_hash": source.get("manifest_hash"),
    }


# ═══════════════════════════════════════════════════════════════
# Grid 搜索 helpers
# ═══════════════════════════════════════════════════════════════


def _grid_semaphore() -> asyncio.Semaphore:
    """M-21: 懒构造 Semaphore, 必须在事件循环内创建以绑定当前 loop."""
    global _GRID_SEMAPHORE
    if _GRID_SEMAPHORE is None:
        _GRID_SEMAPHORE = asyncio.Semaphore(_GRID_CONCURRENCY)
    return _GRID_SEMAPHORE


def _expand_grid(grid: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """笛卡尔积展开 {a: [1,2], b: [3,4]} → [{a:1,b:3}, {a:1,b:4}, {a:2,b:3}, ...].

    HIGH-05 修复 (2026-07-16): 防止高维 / 大量值组合 OOM.
      1. 维度数 ≤ 5 (超过抛 400);
      2. 展开前用 math.prod 预计算组合总量, 超 _GRID_MAX_COMBOS 抛 400;
      3. 用 itertools.islice 限量展开 (防御性, 即便上游绕过预计算也不爆内存).

    L-33 (2026-07-21): 函数从 extras.py 迁到 backtest_common.py 时 (PR #2317)
    HIGH-05 保护丢失, 这里恢复.
    """
    import itertools

    if not grid:
        return [{}]
    # HIGH-05: 维度数上限 5, 防 20 维 × 2 值 = 1M 组合暴力展开
    if len(grid) > 5:
        raise HTTPException(
            status_code=400,
            detail="param_grid dimensions must be ≤ 5",
        )
    # HIGH-05: 预计算组合总量, 防全量物化后才发现超限 (此前的
    # `combos = list(itertools.product(...))` 在 100×100×100 = 1M 维度会先
    # 物化 1M dict 再判断, 直接 OOM).
    total = math.prod(len(vs) for vs in grid.values())
    if total > _GRID_MAX_COMBOS:
        raise HTTPException(
            status_code=400,
            detail=f"Grid too large: {total} > {_GRID_MAX_COMBOS}",
        )
    keys = list(grid.keys())
    values_list = [grid[k] for k in keys]
    # HIGH-05: islice 限量展开 (防御性, 防上游绕过预计算)
    combos = []
    for combo in itertools.islice(itertools.product(*values_list), _GRID_MAX_COMBOS):
        combos.append(dict(zip(keys, combo, strict=False)))
    return combos


_SHARED_TOKEN_TTL = 86400  # 24 小时
_SHARED_MAX_TOKENS = 1000  # 最大 token 数
_SHARED_ACCESS_LOG_MAX = 200  # 每 token 访问日志上限 (内存环形)
# L-33 (2026-07-21): _backtest_shared 在 backtest_jobs.py 的 share/shared_view 路由中
# 被引用但从未定义, 导致 POST /share 与 GET /shared 抛 NameError → 500. 这里补上.
# token → 分享条目的内存映射; 进程重启即丢 (与 _backtest_jobs 同语义).
# 2026-07-22 结构升级: 新条目为 dict
#   {"job_id", "created_at", "ttl_sec", "password_hash", "salt",
#    "operator", "access_log"}
# 旧条目为元组 (job_id, created_at_ts), 由 _normalize_shared_entry 按
# _SHARED_TOKEN_TTL (24h) + 无密码 兼容处理, 无需迁移.
_backtest_shared: dict[str, tuple[str, float] | dict[str, Any]] = {}


def _normalize_shared_entry(entry: tuple[str, float] | dict[str, Any]) -> dict[str, Any]:
    """统一分享 token 条目为新格式 dict.

    旧元组格式 ``(job_id, created_at_ts)`` 按 ``_SHARED_TOKEN_TTL`` (24h)、
    无密码处理; 新 dict 格式补齐缺省字段后返回. 仅供 share 路由使用.
    """
    if isinstance(entry, tuple):
        job_id, created_at = entry
        return {
            "job_id": job_id,
            "created_at": created_at,
            "ttl_sec": _SHARED_TOKEN_TTL,
            "password_hash": None,
            "salt": None,
            "operator": None,
            "access_log": [],
        }
    # dict 就地补齐缺省字段并返回同一引用, 便于 access_log 追加写回
    entry.setdefault("operator", None)
    entry.setdefault("access_log", [])
    if not isinstance(entry["access_log"], list):
        entry["access_log"] = []
    return entry


def _append_share_access(
    entry: dict[str, Any],
    *,
    ok: bool,
    detail: str,
    client_ip: str = "",
) -> None:
    """向分享条目追加访问日志 (就地修改, 限长)."""
    log = entry.get("access_log")
    if not isinstance(log, list):
        log = []
        entry["access_log"] = log
    log.append(
        {
            "ts": time.time(),
            "ok": ok,
            "detail": detail,
            "ip": (client_ip or "")[:64],
        }
    )
    if len(log) > _SHARED_ACCESS_LOG_MAX:
        del log[: len(log) - _SHARED_ACCESS_LOG_MAX]


_SHARED_SAFE_FIELDS = frozenset(
    {
        "job_id",
        "strategy_id",
        "symbol",
        "status",
        "created_at",
        "finished_at",
        "start_date",
        "end_date",
        "metrics",
        "notes",
        # 3.2 (2026-08-04): 分享页契约补全 — 数据周期与数据质量元字段均为结果
        # 元数据 (不含凭证/路径/账户类敏感信息), 脱敏安全, 分享页据此展示
        # 合成数据警示与周期口径.
        "data_period",
        "data_quality",
        "data_warnings",
    }
)


def _owner_allowed_job_ids(user: User) -> set[str] | None | Unknown:
    """AUDIT-2026-07-17 W-02 修复: 返回 user 可见的 job_id 集合.

    用于按 strategy_id 列结果文件的路由 (如 backtest_baseline_trend): 结果文件
    按 job_id 命名, 但文件本身无 operator 字段, 需 cross-reference 内存表
    _backtest_jobs/_walkforward_jobs/_grid_jobs 才能判定归属.

    - admin: 返回 None (调用方语义=全部可见)
    - 非 admin: 仅返回 operator==username 的 job_id. 不在任何内存表的 job_id
      fail-closed 不可见 (与 _check_job_owner L459-460 一致: 无法证明归属则拒绝).

    I2-002 (2026-08-16): 补 DB fallback —— 内存表 LRU 淘汰/进程重启后,
    非 admin 自己的 DB-only job 也必须可见 (重启后趋势历史不消失).

    B7a-03 (2026-10-24): DB 读失败显式三态 —— 返回 Unknown 让调用方按
    is_unknown 标 available=False (fail-closed), 不得把部分可见集折叠成
    确定结论 (DB-only 本人 job 会静默消失, 与「确实没数据」不可区分).
    """
    if user.is_admin:
        return None
    allowed: set[str] = set()
    for table in (_backtest_jobs, _walkforward_jobs, _grid_jobs):
        for jid, job in table.items():
            if job.get("operator") == user.username:
                allowed.add(jid)
    try:
        for jid, job in BacktestJobRepo.load_jobs().items():
            if job.get("operator") == user.username:
                allowed.add(jid)
    except Exception as e:
        logger.warning(f"_owner_allowed_job_ids DB fallback 失败: {e}")
        return UNKNOWN
    return allowed


async def _owner_allowed_job_ids_async(user: User) -> set[str] | None | Unknown:
    """D-9 五期 (2026-08-05): _owner_allowed_job_ids 的 async 变体.

    DB 全表加载下沉工作线程 (baseline_trend 等 async 端点调用), 语义与同步版
    一致 (admin=None, 非 admin 内存三表 + DB fallback, fail-closed).

    B7a-03 (2026-10-24): DB 读失败同显式三态 Unknown (与同步版口径一致).
    """
    if user.is_admin:
        return None
    allowed: set[str] = set()
    for table in (_backtest_jobs, _walkforward_jobs, _grid_jobs):
        for jid, job in table.items():
            if job.get("operator") == user.username:
                allowed.add(jid)
    try:
        db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
    except Exception as e:
        logger.warning(f"_owner_allowed_job_ids_async DB fallback 失败: {e}")
        return UNKNOWN
    for jid, job in db_jobs.items():
        if job.get("operator") == user.username:
            allowed.add(jid)
    return allowed


# ═══════════════════════════════════════════════════════════════
# L-38 (2026-07-21): 内存 + DB 双源 fallback 公共 helper
# ═══════════════════════════════════════════════════════════════
#
# 缺陷: backtest_correlation / statistical_significance / export / baseline_compare
# 各自重复实现 "result = _backtest_results.get(jid); if result is None:
# result = BacktestJobRepo.load_result(jid)", 散落 5+ 处. 双源一致性 / 错误处理 /
# owner 校验前的内存补齐 都各自为政, 漂移风险高.
#
# 收敛到统一 helper: 调用方仅需 job_id, helper 负责内存命中 → DB fallback → 404.
# 同时 helper 把 "DB fallback 后回填内存表" 也统一掉, 避免后续同 job_id 多次查询
# 反复打 DB.


def _get_job_with_db_fallback(job_id: str) -> dict[str, Any] | None:
    """L-38: 内存 → DB 双源 fallback 获取 job dict.

    命中路径:
    1. ``_backtest_jobs[job_id]`` (热数据, 命中即返回).
    2. ``_walkforward_jobs[job_id]`` / ``_grid_jobs[job_id]`` (不同 kind 共享).
    3. ``BacktestJobRepo.load_jobs().get(job_id)`` (冷启动恢复 / 跨进程写入).
       命中后**回填到 ``_backtest_jobs``** (防同 job_id 多次查 DB).

    返回 None 表示 job_id 在任何源都查无 (调用方应抛 404).
    """
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    job = _walkforward_jobs.get(job_id) or _grid_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    db_job: dict[str, Any] | None = None
    load_failed = False
    try:
        db_job = BacktestJobRepo.load_jobs().get(job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.warning(f"_get_job_with_db_fallback: load_jobs 失败 ({job_id}): {e}")
        load_failed = True
    if load_failed:
        return None
    if db_job is not None:
        # 回填内存表避免重复 DB 查询; _backtest_jobs 是权威读路径
        _backtest_jobs[job_id] = db_job
    return _validated_backtest_payload(db_job, job_id) if db_job is not None else None


async def _get_job_with_db_fallback_async(job_id: str) -> dict[str, Any] | None:
    """D-9 五期 (2026-08-05): _get_job_with_db_fallback 的 async 变体.

    全表 load_jobs 下沉工作线程; 命中路径与回填语义与同步版一致.
    """
    job = _backtest_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    job = _walkforward_jobs.get(job_id) or _grid_jobs.get(job_id)
    if job is not None:
        return _validated_backtest_payload(job, job_id)
    db_job: dict[str, Any] | None = None
    load_failed = False
    try:
        _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        db_job = _db_jobs.get(job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.warning(f"_get_job_with_db_fallback_async: load_jobs 失败 ({job_id}): {e}")
        load_failed = True
    if load_failed:
        return None
    if db_job is not None:
        # 回填内存表避免重复 DB 查询; _backtest_jobs 是权威读路径
        _backtest_jobs[job_id] = db_job
    return _validated_backtest_payload(db_job, job_id) if db_job is not None else None


def _get_result_with_db_fallback(job_id: str) -> dict[str, Any] | None:
    """L-38: 内存 → DB 双源 fallback 获取 result dict.

    命中路径:
    1. ``_backtest_results[job_id]`` (热数据).
    2. ``BacktestJobRepo.load_result(job_id)`` (冷启动恢复 / research_worker 跨进程写入).
       命中后**回填到 ``_backtest_results``** (防同 job_id 多次查 DB).

    返回 None 表示 result 不存在或 JSON 解析失败 (调用方应抛 404).
    """
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    db_result: dict[str, Any] | None = None
    load_failed = False
    try:
        db_result = BacktestJobRepo.load_result(job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.warning(f"_get_result_with_db_fallback: load_result 失败 ({job_id}): {e}")
        load_failed = True
    if load_failed:
        return None
    if db_result is not None:
        _backtest_results[job_id] = db_result
    return db_result


async def _get_result_with_db_fallback_async(job_id: str) -> dict[str, Any] | None:
    """D-9 六期 (2026-08-05): _get_result_with_db_fallback 的 async 变体.

    D-9 系列最后一处同族残留: 内存 miss 时单条 load_result 大 JSON
    (100KB-10MB) 反序列化下沉工作线程, 不再冻结调用方事件循环
    (explain/correlation/significance/monte_carlo/export 等 async 端点
    直调同步版). 前置 TTL refresh 走 _maybe_refresh_backtest_tables_async
    (含单飞闸门); 命中路径与回填 _backtest_results 语义与同步版一致,
    mutate 留事件循环线程 (与五期竞态修复口径一致).
    """
    # 内存命中即权威 (对齐评审修复② job 路径口径): 先刷新会把仅内存未落库 (或测试种子) 的 result 抹掉 -> 404。
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    await _maybe_refresh_backtest_tables_async()
    result = _backtest_results.get(job_id)
    if result is not None:
        return _validated_backtest_payload(result, job_id)
    db_result: dict[str, Any] | None = None
    load_failed = False
    try:
        db_result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
    except ValueError:
        raise
    except Exception as e:
        logger.warning(f"_get_result_with_db_fallback_async: load_result 失败 ({job_id}): {e}")
        load_failed = True
    if load_failed:
        return None
    if db_result is not None:
        _backtest_results[job_id] = db_result
    return db_result


def _ensure_job_owner_loaded(job_id: str, user: User) -> dict[str, Any] | None:
    """L-38: 内存未命中时先 DB 补齐再走 _check_job_owner (避免 fail-closed 误判).

    用于 owner 校验前的 job dict 预加载 — 当 job_id 不在内存表 (research_worker
    跨进程写入) 但存在于 DB 时, 先回填内存表, 再让 _check_job_owner 走 owner
    比对; 若 DB 也无则返回 None, 调用方决定是否 fail-closed.

    与 _get_job_with_db_fallback 的区别: 本 helper 仅做"加载"不做 404 决策,
    返回值用于调用方后续逻辑 (如取 strategy_id / parameters 等).
    """
    job = _get_job_with_db_fallback(job_id)
    if job is None:
        return None
    # 显式触发 owner 校验, 抛 HTTPException 由调用方处理 (与散落实现一致)
    _check_job_owner(job_id, user)
    return job


async def _ensure_job_owner_loaded_async(job_id: str, user: User) -> dict[str, Any] | None:
    """D-9 五期 (2026-08-05): _ensure_job_owner_loaded 的 async 变体.

    预加载与 owner 校验的全表 DB 读均下沉工作线程; 语义与同步版一致
    (job 加载不到返回 None, 归属不符抛 403).
    """
    job = await _get_job_with_db_fallback_async(job_id)
    if job is None:
        return None
    # 显式触发 owner 校验, 抛 HTTPException 由调用方处理 (与散落实现一致)
    await _check_job_owner_async(job_id, user)
    return job


def _persist_experiment(exp_id: str, experiment: dict[str, Any]) -> bool:
    """L-27: 写穿实验分组到 DB (供 backtest_deploy 调用).

    I2-018 (2026-08-16): 失败返回 False 由调用方回 503 —— 旧实现吞异常静默报成功,
    内存/DB 分叉且重启丢数据.

    B7a-06 (2026-10-24): 成功/失败均写审计留痕 —— 旧实现只 warning 无审计,
    实验分组变更不可追溯 (B6b-04 端点侧留痕缺口的根因, 在此收口).
    """
    persist_failed = False
    try:
        BacktestExperimentRepo.upsert(experiment)
    except Exception as e:
        logger.warning(f"_persist_experiment upsert 失败 (id={exp_id}): {e}")
        write_audit_log(
            "BACKTEST_EXPERIMENT_PERSIST",
            {"exp_id": exp_id},
            success=False,
            error=str(e),
        )
        persist_failed = True
    else:
        write_audit_log("BACKTEST_EXPERIMENT_PERSIST", {"exp_id": exp_id}, success=True)
    return not persist_failed


def _delete_experiment(exp_id: str) -> bool:
    """L-27: 删除实验分组 DB 行 (供 backtest_deploy 调用). 失败返回 False."""
    delete_failed = False
    try:
        BacktestExperimentRepo.delete(exp_id)
    except Exception as e:
        logger.warning(f"_delete_experiment 失败 (id={exp_id}): {e}")
        delete_failed = True
    return not delete_failed


def _persist_baseline(strategy_id: str, job_id: str, operator: str) -> bool:
    """L-27: 写穿基线映射到 DB (供 backtest_analysis 调用). 失败返回 False (调用方回 503).

    B7a-06 (2026-10-24): 成功/失败均写审计留痕 —— 基线映射变更此前无任何留痕
    (B6b-04 端点侧留痕缺口的根因, 在此收口).
    """
    persist_failed = False
    try:
        BacktestBaselineRepo.upsert(strategy_id, job_id, operator)
    except Exception as e:
        logger.warning(f"_persist_baseline upsert 失败 (sid={strategy_id}): {e}")
        write_audit_log(
            "BACKTEST_BASELINE_PERSIST",
            {"strategy_id": strategy_id, "job_id": job_id, "operator": operator},
            success=False,
            error=str(e),
        )
        persist_failed = True
    else:
        write_audit_log(
            "BACKTEST_BASELINE_PERSIST",
            {"strategy_id": strategy_id, "job_id": job_id, "operator": operator},
            success=True,
        )
    return not persist_failed
