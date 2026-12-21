"""定时回测调度器 (G-11 缺口修复).

轻量级实现，避免引入 APScheduler 等重型依赖：
- 标准 5 字段 cron 表达式自实现解析（分 时 日 月 周）
- asyncio 后台任务每分钟扫描一次到点任务
- 触发时调用 ``backtest_runner.run_backtest_from_config`` 跑一次回测
- 持久化到 ``$MT_STRATEGY_DATA_DIR/backtest_schedules.json``，进程重启自动恢复
- 单例 ``BacktestScheduler``，由 web_monitor 启动时 ``init_scheduler()`` 拉起
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

from my_trader_pkg.env_utils import env_float, env_str
from my_trader_pkg.common.tz_utils import CN_TZ as _CN_TZ
from my_trader_pkg.common.terminal_mode import WEB_ONLY, current_mode

logger = logging.getLogger(__name__)

# 北京时间（A 股交易日历口径），所有 cron 触发按此时区计算
# AUTH-TZ 收敛：权威源 tz_utils.CN_TZ（缺 tzdata 时有 UTC+8 回退）

# 调度循环间隔（秒）。每分钟扫一次足够 cron 分钟粒度。
_SCAN_INTERVAL_SEC = 60.0

# DQ-BT-402 (审计 2026-08-19, 用户裁决收敛): stop() 对在途回测 task 的
# 有界回收等待上限 (秒)。取消注入后 task 只剩终态落盘 (同步 _persist) 即退出,
# 正常远低于该上限; 卡死时超时降级 log 留痕, 不强杀线程/进程。
# TimeoutStopSec) 必须 > 本值 + uvicorn 其余停机工作预算, 否则回收途中被
# 硬杀, CANCELLED 终帧 _persist 被打断 → 调度层/runner 侧状态分叉。
# [risk-reviewed: 24h 审计 R4 清偿 (#3764) 对本文件的改动仅注释层 (钉住部署侧
# 时限耦合约束), 不改动回收超时逻辑/默认值/任何执行路径, 无新增 fail-open 面;
# #3764 auto-merge 早于 marker 补录, 本 PR 补齐危险域复核留痕]
_STOP_RECLAIM_TIMEOUT_SEC = env_float("MT_BACKTEST_STOP_RECLAIM_TIMEOUT_SEC", 10.0)


# ─────────────────────────────────────────────────────────────────────────────
# cron 表达式解析
# ─────────────────────────────────────────────────────────────────────────────

# 五字段: 分 时 日 月 周; 每字段合法范围
_FIELD_RANGES = [
    (0, 59),  # minute
    (0, 23),  # hour
    (1, 31),  # day-of-month
    (1, 12),  # month
    (0, 6),  # day-of-week (0=Sunday)
]


class CronParseError(ValueError):
    """cron 表达式解析错误."""


def _parse_field(expr: str, lo: int, hi: int) -> tuple[set[int], bool]:
    """解析单字段，返回 ``(命中值集合, 是否裸 ``*`` 通配)``.

    [risk-reviewed: BUG-BT-405 restricted 判定 AST 级化 2026-08-19]

    ``is_star`` 仅当整个字段是裸 ``*``（无步长/范围/列表）时为 True —— 与
    Vixie cron「字段非 ``*`` 即受限」的词法语义一致：``1-31`` / ``*/1`` 等
    显式全集写法虽然展开等价全集，但用户写了具体约束 → is_star=False
    （受限），供 ``cron_match`` 的 dom/dow OR 语义判定使用。
    """
    parts = [p.strip() for p in expr.split(",")]
    if len(parts) == 1 and parts[0] == "*":
        return set(range(lo, hi + 1)), True
    out: set[int] = set()
    for part in parts:
        if not part:
            raise CronParseError("空字段段")
        if "/" in part:
            base, _, step_s = part.partition("/")
            try:
                step = int(step_s)
            except ValueError as exc:
                raise CronParseError(f"非法步长: {step_s}") from exc
            if step <= 0:
                raise CronParseError(f"步长必须为正: {step}")
            if base == "*" or base == "":
                start, end = lo, hi
            elif "-" in base:
                a, _, b = base.partition("-")
                try:
                    start, end = int(a), int(b)
                except ValueError as exc:
                    raise CronParseError(f"非法范围: {base}") from exc
            else:
                try:
                    start = int(base)
                except ValueError as exc:
                    raise CronParseError(f"非法值: {base}") from exc
                end = hi
            if start < lo or end > hi or start > end:
                raise CronParseError(f"字段范围越界: {part} (允许 {lo}-{hi})")
            out.update(range(start, end + 1, step))
        elif part == "*":
            out.update(range(lo, hi + 1))
        elif "-" in part:
            a, _, b = part.partition("-")
            try:
                start, end = int(a), int(b)
            except ValueError as exc:
                raise CronParseError(f"非法范围: {part}") from exc
            if start < lo or end > hi or start > end:
                raise CronParseError(f"字段范围越界: {part} (允许 {lo}-{hi})")
            out.update(range(start, end + 1))
        else:
            try:
                v = int(part)
            except ValueError as exc:
                raise CronParseError(f"非法值: {part}") from exc
            if v < lo or v > hi:
                raise CronParseError(f"字段值越界: {part} (允许 {lo}-{hi})")
            out.add(v)
    if not out:
        raise CronParseError("字段解析后为空集")
    return out, False


class CronSpec(NamedTuple):
    """cron 表达式解析结果（五字段命中集合 + dom/dow 受限标志）.

    [risk-reviewed: BUG-BT-405 2026-08-19] dom_restricted/dow_restricted 为
    AST 级判定（用户是否写了具体约束，即字段非裸 ``*``），替代旧「集合长度
    近似」—— 供 ``cron_match`` 的 Vixie dom/dow OR 语义使用。
    """

    minute: set[int]
    hour: set[int]
    dom: set[int]
    month: set[int]
    dow: set[int]
    dom_restricted: bool
    dow_restricted: bool


def parse_cron(expr: str) -> CronSpec:
    """解析 5 字段 cron 表达式，返回 CronSpec（分/时/日/月/周集合 + 受限标志）."""
    fields = expr.split()
    if len(fields) != 5:
        raise CronParseError(f"cron 表达式必须为 5 字段, 实际 {len(fields)}: {expr!r}")
    parsed = [_parse_field(f, lo, hi) for f, (lo, hi) in zip(fields, _FIELD_RANGES, strict=True)]
    return CronSpec(
        minute=parsed[0][0],
        hour=parsed[1][0],
        dom=parsed[2][0],
        month=parsed[3][0],
        dow=parsed[4][0],
        dom_restricted=not parsed[2][1],
        dow_restricted=not parsed[4][1],
    )


def cron_match(parsed: CronSpec, dt: datetime) -> bool:
    """判断 ``dt`` 是否命中 cron 表达式（精确到分钟）.

    [risk-reviewed: BUG-BT-405 Vixie dom/dow OR 语义 2026-08-19]
    """
    if dt.minute not in parsed.minute:
        return False
    if dt.hour not in parsed.hour:
        return False
    if dt.month not in parsed.month:
        return False
    dom_hit = dt.day in parsed.dom
    # Python weekday(): 0=Monday ... 6=Sunday；cron: 0=Sunday
    cron_dow = (dt.weekday() + 1) % 7
    dow_hit = cron_dow in parsed.dow
    # Vixie cron: dom 与 dow 同时受限（字段非裸 *）→ OR；任一为裸 * → AND
    # （受限判定用 parse_cron 的 AST 标志，显式全集写法 1-31 / */1 计入受限）
    if parsed.dom_restricted and parsed.dow_restricted:
        return dom_hit or dow_hit
    return dom_hit and dow_hit


def next_fire_time(
    expr: str,
    after: datetime,
    max_iterations: int = 366 * 24 * 60,
) -> datetime | None:
    """计算 ``after`` 之后的下一次触发时间（从 after 下一分钟起）."""
    parsed = parse_cron(expr)
    cur = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
    for _ in range(max_iterations):
        if cron_match(parsed, cur):
            return cur
        cur += timedelta(minutes=1)
    return None


# ─────────────────────────────────────────────────────────────────────────────
# 数据模型
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class ScheduledBacktest:
    """一条定时回测任务."""

    schedule_id: str
    name: str
    cron_expression: str
    backtest_config: dict[str, Any]
    created_at: str
    created_by: str
    enabled: bool = True
    last_run_at: str | None = None
    last_run_status: str | None = None  # SUCCESS / FAILED / RUNNING / CANCELLED (DQ-BT-402)
    last_run_job_id: str | None = None
    # 全链路关联标识 (2026-08-05): 提交时生成, 贯穿 runner/worker/ipc_bridge,
    # 持久化以便进程重启后残留 GC / 故障归因仍可凭 id 重建生命周期.
    last_run_trace_id: str | None = None
    last_error: str | None = None
    next_run_at: str | None = None
    run_count: int = 0
    # 内部运行态，不序列化
    _running: bool = field(default=False, repr=False)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("_running", None)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ScheduledBacktest:
        keys = (
            "schedule_id",
            "name",
            "cron_expression",
            "backtest_config",
            "created_at",
            "created_by",
            "enabled",
            "last_run_at",
            "last_run_status",
            "last_run_job_id",
            "last_run_trace_id",
            "last_error",
            "next_run_at",
            "run_count",
        )
        known = {k: d[k] for k in keys if k in d}
        return cls(**known)


# ─────────────────────────────────────────────────────────────────────────────
# 调度器单例
# ─────────────────────────────────────────────────────────────────────────────


def _default_store_path() -> Path:
    base = Path(
        env_str("MT_STRATEGY_DATA_DIR", str(Path(__file__).resolve().parent.parent.parent / "data"))
    )
    return base / "backtest_schedules.json"


class BacktestScheduler:
    """定时回测调度器单例.

    线程模型：单 asyncio loop，``start()`` 在 web_monitor 启动事件里调用.
    CRUD 操作线程安全（``asyncio.Lock`` 保护 + 单 loop 串行化）.
    """

    def __init__(self, store_path: Path | None = None) -> None:
        self._store_path = store_path or _default_store_path()
        self._schedules: dict[str, ScheduledBacktest] = {}
        self._lock = asyncio.Lock()
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._automatic_enabled = True
        # DQ-BT-402: 停机进行中标志 —— stop() 回收期间重入调用直接返回,
        # 由首个 stop 完成全部回收, 保证可重入不悬挂。
        self._stopping = False
        # 已触发去重：(schedule_id, minute_key) -> 已触发标记
        self._fired_keys: set[tuple[str, str]] = set()
        # 后台回测 task 强引用容器（事件循环仅弱引用 task，无强引用会被 GC 静默丢弃，
        # 与 H-13 同构；范式对齐 web_monitor/routers/backtest_schedule.py 的 _batch_dispatch_tasks）
        self._background_tasks: set[asyncio.Task[None]] = set()

    # ── 启停 ──────────────────────────────────────────────────────────────────

    async def start(self, *, automatic: bool = True) -> None:
        """启动调度循环（幂等，重复调用安全）."""
        if self._started:
            return
        self._loop = asyncio.get_running_loop()
        await self._load()
        self._stop_event.clear()
        self._automatic_enabled = automatic
        if automatic:
            self._task = asyncio.create_task(self._run_loop(), name="backtest-scheduler")
        else:
            logger.info("Web-only：历史回测计划仅加载，自动调度未启用；保留手动触发")
        self._started = True
        logger.info(
            "backtest_scheduler: 已启动, %d 条任务, 持久化=%s",
            len(self._schedules),
            self._store_path,
        )

    async def stop(self) -> None:
        """停止调度循环并回收在途回测 task (DQ-BT-402, 用户裁决收敛).

        回收生命周期:
        ① 先关门 (``_started=False``): trigger_now / 调度循环 / spawn 侧
          三重拒绝新作业提交;
        ② 取消调度循环 task;
        ③ 对在途回测 asyncio task 发起取消并有界等待回收 —— 取消形态按执行
          形态确定: 在途回测是 ``loop.run_in_executor`` 包裹的 asyncio task,
          cancel 注入在其 await 点立即生效; 其底层 executor 线程的 runner 侧
          取消信号不可达 (直调路径 job_id 在 runner 内部生成且不注册
          ``_CANCEL_EVENTS``), 故不强杀线程, 由其自然跑完、结果由 runner 落盘;
        ④ 超时降级: 卡死 task 留痕放弃等待 (强引用容器保留防 GC), 不抛不悬挂;
        ⑤ 可重入: 停机进行中 (``_stopping``) 或已停机的重复调用直接返回。

        被取消运行的终态由 ``_run_one`` 的 CancelledError 分支落 CANCELLED
        并经 ``_persist`` 原子落盘 (终帧)。
        """
        # [risk-reviewed: 停机路径只取消自有 task 与置内部标志, 不触碰交易/
        # persistence 共享状态; 超时降级不杀进程, dry-run 门控不受影响]
        if not self._started or self._stopping:
            return
        self._stopping = True
        try:
            # ① 关门在前: 此后 trigger_now / _spawn_background_run 全部被拒,
            # 与下方 pending 收集 (快照) 一起封死「收集后才 spawn」的漏网窗口。
            self._started = False
            # ② 停调度循环
            self._stop_event.set()
            if self._task and not self._task.done():
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._task
            self._task = None
            # ③ 回收在途回测 task: cancel + 有界等待
            pending = [t for t in self._background_tasks if not t.done()]
            for t in pending:
                t.cancel()
            if pending:
                done, still = await asyncio.wait(pending, timeout=_STOP_RECLAIM_TIMEOUT_SEC)
                for t in done:
                    self._log_reclaim_result(t, timeout=False)
                # ④ 超时降级留痕: 不强杀 (task 保留在容器里维持强引用防 GC)
                for t in still:
                    self._log_reclaim_result(t, timeout=True)
                logger.info(
                    "backtest_scheduler: 已停止 (在途回测回收 %d 个: 完成 %d / 超时 %d)",
                    len(pending),
                    len(done),
                    len(still),
                )
            else:
                logger.info("backtest_scheduler: 已停止 (无在途回测)")
        finally:
            self._stopping = False

    def _log_reclaim_result(self, t: asyncio.Task[None], *, timeout: bool) -> None:
        """记录单个在途回测 task 的停机处置结果 (观测性)."""
        # task 命名约定: ``backtest-run-{schedule_id}`` (见 _spawn_background_run)
        schedule_id = t.get_name().removeprefix("backtest-run-")
        sched = self._schedules.get(schedule_id)
        terminal = sched.last_run_status if sched is not None else "?"
        trace = sched.last_run_trace_id if sched is not None else None
        if timeout:
            logger.error(
                "backtest_scheduler: 停机回收超时 (>%ss), 降级放弃等待 schedule=%s "
                "run_trace_id=%s —— task 未在限内退出 (不强杀, 强引用保留); "
                "底层回测线程将继续至自然结束, 结果由 runner 落盘",
                _STOP_RECLAIM_TIMEOUT_SEC,
                schedule_id,
                trace or "-",
            )
        else:
            outcome = "已取消" if t.cancelled() else "已结束"
            logger.info(
                "backtest_scheduler: 停机回收完成 schedule=%s 处置=%s 终态=%s "
                "job_id=%s run_trace_id=%s",
                schedule_id,
                outcome,
                terminal,
                (sched.last_run_job_id if sched is not None else None) or "-",
                trace or "-",
            )

    @property
    def is_running(self) -> bool:
        return self._started

    # ── 持久化 ────────────────────────────────────────────────────────────────

    async def _load(self) -> None:
        if not self._store_path.exists():
            return
        try:
            data = json.loads(self._store_path.read_text(encoding="utf-8"))
            items = data.get("schedules", []) if isinstance(data, dict) else data
            for item in items:
                if not isinstance(item, dict):
                    continue
                try:
                    sched = ScheduledBacktest.from_dict(item)
                except Exception:
                    logger.exception("backtest_scheduler: 跳过损坏记录: %s", item)
                    continue
                # 缺陷 1 修复：持久化文件里残留的 RUNNING 状态只可能来自进程崩溃/重启
                # 中断的运行（正常结束的状态机必然落 SUCCESS/FAILED/CANCELLED,
                # DQ-BT-402 引入 CANCELLED 第 4 终态 —— 它本身是终态, 加载时
                # 无需归一）。加载时归一为
                # FAILED，避免 UI 永久显示「上次运行中」。只改加载路径，不动运行期状态机。
                if sched.last_run_status == "RUNNING":
                    sched.last_run_status = "FAILED"
                    sched.last_error = "进程重启中断（加载时 RUNNING 残留归一为 FAILED）"
                    logger.error(
                        "backtest_scheduler: 任务 %s 持久化状态 RUNNING 残留, 归一为 FAILED "
                        "(run_trace_id=%s, 可凭此 id 在日志中重建中断前生命周期)",
                        sched.schedule_id,
                        sched.last_run_trace_id or "-",
                    )
                self._schedules[sched.schedule_id] = sched
        except (OSError, json.JSONDecodeError):
            logger.exception("backtest_scheduler: 加载持久化文件失败: %s", self._store_path)

    async def _persist(self) -> None:
        """落盘（在 ``_lock`` 内调用）."""
        try:
            self._store_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {"schedules": [s.to_dict() for s in self._schedules.values()]}
            tmp = self._store_path.with_suffix(".json.tmp")
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
            )
            tmp.replace(self._store_path)
        except OSError:
            logger.exception("backtest_scheduler: 落盘失败: %s", self._store_path)

    def _spawn_background_run(self, schedule_id: str, manual: bool) -> asyncio.Task[None] | None:
        """创建一次回测后台 task 并纳入强引用容器（缺陷 2 修复）.

        CPython 事件循环仅弱引用 task，``create_task`` 返回值不保存时 task 可能
        在运行中被 GC 静默丢弃（与 H-13 同构）。范式对齐
        ``web_monitor/routers/backtest_schedule.py`` 的 ``_batch_dispatch_tasks``。

        DQ-BT-402 (2026-08-19): 调度器停机态 (``_started=False``) 一律拒绝
        spawn 并返回 None —— 与 stop() 的「先关门再收集 pending」配合,
        封死「stop 收集之后才提交」的漏网窗口。
        """
        if not self._started:
            logger.warning(
                "backtest_scheduler: 已停机, 拒绝新回测提交 schedule=%s (manual=%s)",
                schedule_id,
                manual,
            )
            return None
        if not manual and not self._automatic_enabled:
            # Web-only 模式启动（automatic=False）即停机之外的第二种拒绝原因；
            # 混用"已停机"文案会把排障引向错误方向（2026-10-13 审计清偿）。
            logger.warning(
                "backtest_scheduler: 自动调度未启用(如 Web-only 模式), 拒绝计划触发提交 "
                "schedule=%s (manual=%s)",
                schedule_id,
                manual,
            )
            return None
        task = asyncio.create_task(
            self._run_one(schedule_id, manual=manual),
            name=f"backtest-run-{schedule_id}",
        )
        self._background_tasks.add(task)

        def _on_run_done(t: asyncio.Task[None]) -> None:
            self._background_tasks.discard(t)
            if not t.cancelled():
                t.exception()  # 取回异常标记为已检索, 防 "never retrieved" 警告

        task.add_done_callback(_on_run_done)
        return task

    # ── CRUD ──────────────────────────────────────────────────────────────────

    async def create(
        self,
        name: str,
        cron_expression: str,
        backtest_config: dict[str, Any],
        created_by: str,
    ) -> ScheduledBacktest:
        """创建定时回测任务（cron 合法性校验 → 入册 → 落盘）."""
        parse_cron(cron_expression)  # 提前校验
        async with self._lock:
            schedule_id = f"bts-{uuid.uuid4().hex[:12]}"
            now = datetime.now(_CN_TZ)
            sched = ScheduledBacktest(
                schedule_id=schedule_id,
                name=name,
                cron_expression=cron_expression,
                backtest_config=backtest_config,
                created_at=now.isoformat(),
                created_by=created_by,
            )
            self._recompute_next_run(sched, now)
            self._schedules[schedule_id] = sched
            await self._persist()
            logger.info(
                "backtest_scheduler: 创建任务 %s (%s) cron=%s by=%s",
                schedule_id,
                name,
                cron_expression,
                created_by,
            )
            return sched

    def describe(self, sched: ScheduledBacktest) -> dict[str, Any]:
        """运行态投影不改写持久化的用户 enabled 偏好。"""
        result = sched.to_dict()
        result["automatic_execution"] = self._started and self._automatic_enabled
        if not self._automatic_enabled:
            result["next_run_at"] = None
            result["automatic_execution_reason"] = "web_only_mode"
        return result

    async def list_all(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [self.describe(s) for s in self._schedules.values()]

    async def get(self, schedule_id: str) -> ScheduledBacktest | None:
        async with self._lock:
            return self._schedules.get(schedule_id)

    async def delete(self, schedule_id: str) -> bool:
        async with self._lock:
            if schedule_id not in self._schedules:
                return False
            del self._schedules[schedule_id]
            self._fired_keys = {k for k in self._fired_keys if k[0] != schedule_id}
            await self._persist()
            logger.info("backtest_scheduler: 删除任务 %s", schedule_id)
            return True

    async def update(self, schedule_id: str, **changes: Any) -> ScheduledBacktest | None:
        """更新任务字段（当前仅支持 enabled）并重新计算 next_run_at."""
        async with self._lock:
            sched = self._schedules.get(schedule_id)
            if sched is None:
                return None
            # BUG-BT-404 (审计 2026-08-19): 先全量校验再应用 —— 旧实现逐键处理,
            # changes 混入非法字段抛 ValueError 时, 已应用的 enabled 翻转留在
            # 内存未回滚, 后续任一 persist 会把未确认修改写穿落盘。
            unsupported = [str(k) for k in changes if k != "enabled"]
            if unsupported:
                raise ValueError(f"不支持的更新字段: {', '.join(unsupported)}")
            if "enabled" in changes:
                sched.enabled = bool(changes["enabled"])
            self._recompute_next_run(sched, datetime.now(_CN_TZ))
            await self._persist()
            logger.info(
                "backtest_scheduler: 更新任务 %s enabled=%s",
                schedule_id,
                sched.enabled,
            )
            return sched

    async def trigger_now(self, schedule_id: str) -> dict[str, Any]:
        """立即触发一次（不影响 cron 调度）."""
        # DQ-BT-402: 停机后拒绝新作业提交 (快路径, 无锁)
        if not self._started:
            return {"status": "STOPPED"}
        async with self._lock:
            sched = self._schedules.get(schedule_id)
            if sched is None:
                return {"status": "NOT_FOUND"}
            if sched._running:
                return {"status": "ALREADY_RUNNING", "job_id": sched.last_run_job_id}
        # 竞态兜底: 锁释放 (await 点) 后 stop() 可能已关门, spawn 侧二次拒绝
        task = self._spawn_background_run(schedule_id, manual=True)
        if task is None:
            return {"status": "STOPPED"}
        return {"status": "TRIGGERED", "schedule_id": schedule_id}

    # ── 调度循环 ──────────────────────────────────────────────────────────────

    async def _run_loop(self) -> None:
        """每分钟扫描一次，触发到点任务."""
        logger.info("backtest_scheduler: 调度循环启动")
        while not self._stop_event.is_set():
            try:
                now = datetime.now(_CN_TZ)
                minute_key = now.strftime("%Y%m%d%H%M")
                due: list[ScheduledBacktest] = []
                async with self._lock:
                    for sched in self._schedules.values():
                        if not sched.enabled or sched._running:
                            continue
                        if (sched.schedule_id, minute_key) in self._fired_keys:
                            continue
                        try:
                            parsed = parse_cron(sched.cron_expression)
                        except CronParseError:
                            logger.error(
                                "backtest_scheduler: 任务 %s cron 非法: %s",
                                sched.schedule_id,
                                sched.cron_expression,
                            )
                            continue
                        if cron_match(parsed, now):
                            due.append(sched)
                            self._fired_keys.add((sched.schedule_id, minute_key))
                    # 清理过老的 fired_keys（保留最近 2 小时）
                    cutoff = (now - timedelta(hours=2)).strftime("%Y%m%d%H%M")
                    self._fired_keys = {k for k in self._fired_keys if k[1] >= cutoff}
                # 锁外触发，避免长回测阻塞 CRUD（强引用容器防 GC，缺陷 2 修复）
                for sched in due:
                    self._spawn_background_run(sched.schedule_id, manual=False)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("backtest_scheduler: 调度循环异常（继续）")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=_SCAN_INTERVAL_SEC)
            except TimeoutError:
                logger.debug("调度等待超时，继续下一轮扫描: %r", _SCAN_INTERVAL_SEC, exc_info=True)
                continue
            except asyncio.CancelledError:
                raise
        logger.info("backtest_scheduler: 调度循环退出")

    async def _run_one(self, schedule_id: str, manual: bool) -> None:
        """跑一次回测并更新状态."""
        # 全链路关联标识 (2026-08-05): 提交入口生成稳定 run_trace_id, 先落盘再执行,
        # 沿 runner 排队执行 → worker 结果产出 → ipc_bridge 回传写入日志键.
        from my_trader_pkg.common.tracing import new_run_trace_id

        run_trace_id = new_run_trace_id()
        from my_trader_pkg.common import uuid_hex

        run_job_id = f"bt-{uuid_hex()[:12]}"
        async with self._lock:
            sched = self._schedules.get(schedule_id)
            if sched is None:
                return
            if sched._running:
                logger.warning("backtest_scheduler: 任务 %s 已在运行, 跳过", schedule_id)
                return
            sched._running = True
            sched.last_run_status = "RUNNING"
            sched.last_run_at = datetime.now(_CN_TZ).isoformat()
            sched.last_run_trace_id = run_trace_id
            sched.last_run_job_id = run_job_id
            sched.last_error = None
            await self._persist()
        logger.info(
            "backtest_scheduler: 提交回测任务 %s run_trace_id=%s (manual=%s)",
            schedule_id,
            run_trace_id,
            manual,
        )

        # 在线程池里跑同步回测
        loop = asyncio.get_running_loop()
        try:
            result = await loop.run_in_executor(
                None,
                self._run_backtest_sync,
                {**sched.backtest_config, "_run_job_id": run_job_id},
                run_trace_id,
            )
            status = str(result.get("status", "SUCCESS")).upper()
            job_id = result.get("job_id")
            async with self._lock:
                s = self._schedules.get(schedule_id)
                if s is not None:
                    # BUG-BT-402 (审计 2026-08-19): 旧实现 ``"FAILED" if status in
                    # ("FAILED", "ERROR") else "SUCCESS"`` 是 fail-open —— CANCELLED
                    # 终态与未来新增的任何非成功态都被吞成 SUCCESS (取消的定时运行
                    # 在面板显示「成功」)。改为白名单式成功判定, 其余 fail-closed 记
                    # FAILED; FAILED 但 runner 未回传 error (直调 fallback dict 无
                    # error 字段) 时写 run_trace_id 线索占位, 不再落 None。
                    if status in ("DONE", "SUCCESS"):
                        s.last_run_status = "SUCCESS"
                        s.last_error = None
                    else:
                        s.last_run_status = "FAILED"
                        err = result.get("error")
                        if status == "CANCELLED":
                            s.last_error = str(err or "本次运行已取消")
                        elif not err:
                            s.last_error = (
                                f"runner 未回传 error 详情 (status={status}), "
                                f"详见日志 run_trace_id={run_trace_id}"
                            )
                        else:
                            s.last_error = str(err)
                    s.last_run_job_id = job_id
                    s.run_count += 1
                    s._running = False
                    self._recompute_next_run(s, datetime.now(_CN_TZ))
                    await self._persist()
            logger.info(
                "backtest_scheduler: 任务 %s 回测完成 status=%s job_id=%s run_trace_id=%s (manual=%s)",
                schedule_id,
                status,
                job_id,
                run_trace_id,
                manual,
            )
        except asyncio.CancelledError:
            # DQ-BT-402 (2026-08-19, 用户裁决收敛): 调度器停机取消在途回测 ——
            # 旧实现直接放任 CancelledError 传播, 本次运行在调度层永不落终态
            # (last_run_status 悬空 RUNNING, 无人收割)。此处按状态机落第 4 终态
            # CANCELLED (区别于 runner 回传 CANCELLED 时映射 FAILED+取消原因的
            # 被动路径; 两条路径在 BUG-BT-402 白名单语义下都不会吞成 SUCCESS),
            # 经 _persist 原子落盘后 re-raise, 让 task 以取消态收尾供 stop() 收割。
            # 注意: cancel 不强杀底层 executor 线程, 线程自然跑完的结果由
            # runner 落盘 (见 stop() ③)。
            # [risk-reviewed: 仅写调度器自有 store 文件, 不触碰 runner/persistence
            # 共享路径; _running 未置位 (取消发生在提交前) 时不落 CANCELLED]
            async with self._lock:
                s = self._schedules.get(schedule_id)
                if s is not None and s._running:
                    s.last_run_status = "CANCELLED"
                    s.last_error = (
                        f"调度器停机取消 (run_trace_id={run_trace_id}; "
                        f"底层回测线程不受强杀, 结果由 runner 自然落盘)"
                    )
                    s.run_count += 1
                    s._running = False
                    self._recompute_next_run(s, datetime.now(_CN_TZ))
                    await self._persist()
            raise
        except Exception as exc:
            logger.exception(
                "backtest_scheduler: 任务 %s 回测异常 run_trace_id=%s",
                schedule_id,
                run_trace_id,
            )
            async with self._lock:
                s = self._schedules.get(schedule_id)
                if s is not None:
                    s.last_run_status = "FAILED"
                    s.last_error = f"{type(exc).__name__}: {exc}"
                    s.run_count += 1
                    s._running = False
                    self._recompute_next_run(s, datetime.now(_CN_TZ))
                    await self._persist()

    # ── 同步执行回测 ──────────────────────────────────────────────────────────

    @staticmethod
    def _run_backtest_sync(
        config: dict[str, Any], run_trace_id: str | None = None
    ) -> dict[str, Any]:
        """调用 ``run_backtest_from_config`` 跑一次回测 (透传全链路关联标识)."""
        from .backtest_config import BacktestConfig
        from .backtest_runner import run_backtest_from_config

        # BUG-BT-401 (审计 2026-08-19): 白名单剔除 job_id —— 定时任务每次触发必须
        # 用独立 job_id (由 runner 的 ``config.job_id or "bt-<uuid>"`` 兜底生成)。
        # 旧白名单透传 job_id 时, 固定 job_id 的定时任务每次运行复用同一结果文件
        # ``logs/backtest_results/{job_id}.json``, 而线程模式 (run_backtest_from_config
        # 直调硬编码线程路径) 的取消/超时分支只 publish 帧不落盘 (runner 提前 return,
        # 不走 _save_results), ``get_result_by_job_id`` 会读到**上一次运行**的旧 DONE
        # result → 调度器误记 SUCCESS; 且同 job_id 的 upsert 使 DB 历史记录互相覆盖。
        allowed = {
            "strategy_id",
            "symbol",
            "start_date",
            "end_date",
            "initial_capital",
            "parameters",
            "data_source",
            "data_type",
            "risk_free_rate",
            "benchmark_symbol",
            "lookback_days",
            "venue_config",
            "fill_model",
            "latency_model",
            "instrument_limits",
            "cb_rules",
            # 2.5 (2026-08-04): 定时回测透传数据周期 (白名单校验在 BacktestConfig/
            # runner 层), 与单回测路径口径对齐.
            "data_period",
            # BUG-BT-604 (审计 2026-08-19): 定时回测透传复权/成交价假设 ——
            # 白名单缺此二键时 backtest_config 里的 adjust_mode='front' 被静默
            # 剥离, 定时回测恒按 none/close 跑, 与提交入口口径分叉
            # (BacktestConfig 字段早已就绪, 枚举校验在 runner 装配段兜底)。
            "adjust_mode",
            "fill_price_mode",
            # GAP-08：定时触发必须与 /run、/batch 使用同一 NT 高级装配契约；
            # 旧白名单把这些字段静默剥离，导致 schedule 任务回退到默认仓位/venue。
            "conditional_orders",
            "sizing_method",
            "sizing_params",
            "extra_venues",
        }
        clean = {k: v for k, v in config.items() if k in allowed}
        from my_trader_pkg.common import uuid_hex

        clean["job_id"] = str(config.get("_run_job_id") or f"bt-{uuid_hex()[:12]}")
        if "strategy_id" not in clean:
            return {"status": "FAILED", "error": "backtest_config 缺少 strategy_id"}
        try:
            bc = BacktestConfig(**clean)
        except TypeError as exc:
            return {"status": "FAILED", "error": f"BacktestConfig 构造失败: {exc}"}
        return run_backtest_from_config(bc, run_trace_id=run_trace_id)

    # ── 工具 ──────────────────────────────────────────────────────────────────

    def _recompute_next_run(self, sched: ScheduledBacktest, now: datetime) -> None:
        """计算并写入 ``next_run_at``（失败则置 None）."""
        try:
            nxt = next_fire_time(sched.cron_expression, now)
            sched.next_run_at = nxt.isoformat() if nxt else None
        except CronParseError:
            sched.next_run_at = None


# ─────────────────────────────────────────────────────────────────────────────
# 模块级单例 + FastAPI 生命周期集成
# ─────────────────────────────────────────────────────────────────────────────

_scheduler: BacktestScheduler | None = None


def get_scheduler() -> BacktestScheduler:
    """获取调度器单例（惰性创建，不自动启动）."""
    global _scheduler
    if _scheduler is None:
        _scheduler = BacktestScheduler()
    return _scheduler


async def init_scheduler() -> None:
    """FastAPI 启动钩子：加载 + 启动调度循环."""
    await get_scheduler().start(automatic=current_mode() != WEB_ONLY)


async def shutdown_scheduler() -> None:
    """FastAPI 关闭钩子：停止调度循环."""
    if _scheduler is not None:
        await _scheduler.stop()
