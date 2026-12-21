"""B20 进程运行时完整性监控模块.

增强 runtime_invariant_checker 的运行时完整性维度：
- 心跳丢失检测（双计时器）：seq 侧监控 DynAuditEmitter 事件流停滞，
  ack 侧监控引擎主循环 stall；超时各自触发 CRITICAL 告警
- 进程退出审计：记录正常/异常退出事件及退出码
- 内存/线程异常检测：RSS 超限或线程数突变时告警

双计时器拆分（R8 工程债三项设计稿 §2，2026-09-07）：
- 旧实现 seq 前进与 heartbeat_ack 共用同一计时器 ``_last_hb_ts`` ——
  主循环 stall 时 emitter 心跳线程仍在发包，seq 前进持续刷新计时器，
  HEARTBEAT_LOSS 永不触发（反向同理）。单一告警无法区分是哪一侧死了。
- 拆分后：``_last_seq_ts``（seq 前进刷新 → HEARTBEAT_LOSS_SEQ）与
  ``_last_ack_ts``（heartbeat_ack 刷新 → HEARTBEAT_LOSS_LOOP）各自独立
  计时、独立 fired-once 边沿；旧名 HEARTBEAT_LOSS 不再发出。

设计原则：
- daemon 线程，不阻塞主进程退出
- fail-safe：内部异常仅 debug 日志
- 与 DynAuditEmitter 解耦（通过 seq 探测心跳）；ack 侧不依赖 emitter

冻结取证字段（B1，心跳冻结专项 SPEC §2，2026-09-25）：
``HEARTBEAT_LOSS_SEQ`` / ``HEARTBEAT_LOSS_LOOP`` 的 payload 除判定值外，另带
``stall_started_at`` / ``stall_detected_at`` / ``check_interval_sec`` / ``rss_mb`` /
``seq_age_sec`` / ``ack_age_sec`` / ``peer_age_sec`` / ``last_seq`` 等取证字段，使每次冻结可
**事后单点定因**（不必再翻 MB 级日志找空档），并能由**单条事件**分辨进程级冻结与单侧线程问题。
纯增量：不改阈值、不改判定时钟源、不改告警边沿语义。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.common.unknown import is_unknown

logger = logging.getLogger("hx.process_integrity")

# 默认参数
_DEFAULT_SEQ_TIMEOUT_SEC = 90.0  # seq 侧超时（emitter 事件流停滞；3 倍默认 30s 间隔）
_DEFAULT_LOOP_TIMEOUT_SEC = 90.0  # ack 侧超时（引擎主循环 stall）
_DEFAULT_CHECK_INTERVAL_SEC = 15.0  # 检查周期
_DEFAULT_RSS_LIMIT_MB = 2048.0  # RSS 上限
_DEFAULT_THREAD_JUMP_RATIO = 3.0  # 线程数突变倍数


class ProcessIntegrityMonitor:
    """进程运行时完整性监控器（双计时器心跳检测）.

    Parameters
    ----------
    emitter : object | None
        DynAuditEmitter 实例（用于读取 current_seq 和发射事件）.
    seq_timeout_sec : float
        seq 侧心跳超时秒数（emitter 事件流停滞告警）.
    loop_timeout_sec : float
        ack 侧心跳超时秒数（引擎主循环 stall 告警）.
    check_interval_sec : float
        检查周期秒数.
    rss_limit_mb : float
        RSS 内存上限 MB（0=禁用）.
    thread_jump_ratio : float
        线程数突变告警倍数（0=禁用）.
    """

    def __init__(
        self,
        emitter: Any | None = None,
        *,
        seq_timeout_sec: float = _DEFAULT_SEQ_TIMEOUT_SEC,
        loop_timeout_sec: float = _DEFAULT_LOOP_TIMEOUT_SEC,
        check_interval_sec: float = _DEFAULT_CHECK_INTERVAL_SEC,
        rss_limit_mb: float = _DEFAULT_RSS_LIMIT_MB,
        thread_jump_ratio: float = _DEFAULT_THREAD_JUMP_RATIO,
    ) -> None:
        self._emitter = emitter
        self._seq_timeout = seq_timeout_sec
        self._loop_timeout = loop_timeout_sec
        self._check_interval = check_interval_sec
        self._rss_limit = rss_limit_mb
        self._rss_warn_logged = False
        self._thread_jump_ratio = thread_jump_ratio

        self._lock = threading.Lock()
        self._last_seq: int = -1
        # 双计时器：seq 侧（事件流）与 ack 侧（主循环）独立计时、独立告警边沿
        # PIM-01 (audit 2026-09-16): 心跳/年龄统一 monotonic —— 墙钟回拨(age 为负)
        # 会掩蔽真实 stall 告警(前跳则假 CRITICAL 骚扰)。
        self._last_seq_ts: float = time.monotonic()
        self._seq_alert_fired: bool = False
        self._last_ack_ts: float = time.monotonic()
        self._loop_alert_fired: bool = False
        # B1（心跳冻结专项 SPEC §2-B1，2026-09-25 在 master 版重做）：冻结**起止时刻**
        # 用墙钟锚点记录，仅供事件取证展示；一切判定与告警边沿仍由 monotonic 驱动
        # （PIM-01 语义不变）。
        self._last_seq_wall: float = time.time()
        self._last_ack_wall: float = time.time()
        self._mem_alert_fired: bool = False
        #: RSS 读值未知（Unknown）的告警边沿（exec-20260926，与 _mem_alert_fired 独立）
        self._mem_unknown_fired: bool = False
        self._thread_alert_fired: bool = False
        # R4-P2：一次故障边沿一个稳定 incident_id，恢复事件携带同一 ID，
        # 让 dyn_audit/告警消费方能把 loss→recovery 关联成完整生命周期。
        self._incidents: dict[str, dict[str, Any]] = {}
        self._baseline_threads: int = 0
        self._alert_count: int = 0
        self._running = False
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def alert_count(self) -> int:
        """累计告警次数."""
        return self._alert_count

    @property
    def running(self) -> bool:
        return self._running

    # ── 生命周期 ─────────────────────────────────────────────────

    def start(self) -> None:
        """启动监控线程."""
        with self._lock:
            if self._running:
                return
            self._running = True
        self._stop_event.clear()
        self._baseline_threads = threading.active_count()
        with self._lock:
            self._last_seq_ts = time.monotonic()
            self._last_ack_ts = time.monotonic()
            self._last_seq_wall = time.time()
            self._last_ack_wall = time.time()
        # 记录初始 seq
        if self._emitter is not None:
            with contextlib.suppress(Exception):
                self._last_seq = self._emitter.current_seq
        self._thread = threading.Thread(
            target=self._monitor_loop,
            name="process-integrity-monitor",
            daemon=True,
        )
        self._thread.start()
        logger.info("ProcessIntegrityMonitor 已启动")

    def stop(self) -> None:
        """停止监控线程."""
        self._running = False
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    # ── 进程退出审计 ─────────────────────────────────────────────

    def record_exit(self, exit_code: int = 0, reason: str = "normal") -> None:
        """记录进程退出事件.

        Parameters
        ----------
        exit_code : int
            退出码（0=正常）.
        reason : str
            退出原因描述.
        """
        severity = "INFO" if exit_code == 0 else "CRITICAL"
        self._emit(
            "PROCESS_EXIT",
            severity,
            {"exit_code": exit_code, "reason": reason},
        )

    # ── 手动心跳确认（ack 侧计时器唯一刷新方） ───────────────────

    def heartbeat_ack(self) -> None:
        """外部确认主循环存活（刷新 ack 侧计时器、复位 LOOP 边沿并闭环保留）.

        只作用于 ack 侧 —— seq 侧计时器不受影响（双计时器拆分核心语义：
        主循环 tick 不得掩蔽 emitter 事件流停滞告警）。

        incident 闭环保留（2026-09-23 修）：LOOP 边沿若已 fired，本方法**是唯一**
        能观察到「主循环恢复」的钩子 —— ``_last_ack_ts`` 只在 ``start()`` 与本
        方法写入、``_check_ack()`` 只读，故恢复判定只能落在这里。对称于 seq 侧
        ``_check_heartbeat`` 前进分支的 ``_resolve_incident("seq")``，此处补发
        ``HEARTBEAT_RECOVERED``。

        缺此分支的后果（loop 侧 incident 永不 pop）：
        ① ``HEARTBEAT_RECOVERED`` 在 loop 侧**零发出** ⇒ loss→recovery 无法配对，
           与 ``_start_incident`` 的「一次故障边沿一个稳定 incident_id」契约相反；
        ② 后续每次 stall 复用**同一** incident_id（``_start_incident`` 命中既有
           记录即原样返回）⇒ 消费方无法区分「同一故障延续」与「新的独立故障」。
        生产实证（2026-09-23）：``dyn_audit_events.jsonl`` 计 LOSS_LOOP=260 /
        RECOVERED=66 ⇒ loop 侧恢复理论值 0；同一 ``pim-loop-*`` incident_id
        连续 firing 且 age 递增（96.3 → 93.8 → 179.6）。

        ``_resolve_incident`` 对「无 incident」返回早退，故外部直接置位
        ``_loop_alert_fired``（测试/复位形态）不会产生多余事件。
        """
        with self._lock:
            was_firing = self._loop_alert_fired
            self._last_ack_ts = time.monotonic()
            self._last_ack_wall = time.time()
            self._loop_alert_fired = False
            if was_firing:
                self._resolve_incident("loop")

    # ── 快照 ─────────────────────────────────────────────────────

    def snapshot(self) -> dict[str, Any]:
        """返回监控状态快照."""
        with self._lock:
            now = time.monotonic()
            seq_age = now - self._last_seq_ts
            ack_age = now - self._last_ack_ts
            return {
                "running": self._running,
                "alert_count": self._alert_count,
                "last_seq": self._last_seq,
                "seq_age_sec": round(seq_age, 1),
                "ack_age_sec": round(ack_age, 1),
                # 过渡键（保留一个发布周期后移除）：两侧最差年龄
                "hb_age_sec": round(max(seq_age, ack_age), 1),
                "baseline_threads": self._baseline_threads,
                "current_threads": threading.active_count(),
                "incidents": {kind: dict(record) for kind, record in self._incidents.items()},
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _monitor_loop(self) -> None:
        """监控主循环（双侧检查各自独立兜异常——一侧异常不得跳过另一侧）."""
        while not self._stop_event.is_set():
            self._stop_event.wait(self._check_interval)
            if self._stop_event.is_set():
                break
            for check in (
                self._check_heartbeat,
                self._check_ack,
                self._check_memory,
                self._check_threads,
            ):
                try:
                    check()
                except Exception:
                    logger.debug("process_integrity %s error", check.__name__, exc_info=True)

    def _check_heartbeat(self) -> None:
        """seq 侧：检测 emitter 事件流是否停滞（emitter 缺席时跳过本侧）."""
        if self._emitter is None:
            return
        try:
            current_seq = self._emitter.current_seq
        except Exception:
            return

        with self._lock:
            if current_seq > self._last_seq:
                # 有新事件产生，事件流活跃
                self._last_seq = current_seq
                self._last_seq_ts = time.monotonic()
                self._last_seq_wall = time.time()
                if self._seq_alert_fired:
                    self._resolve_incident("seq")
                self._seq_alert_fired = False
            else:
                age = time.monotonic() - self._last_seq_ts
                if age > self._seq_timeout and not self._seq_alert_fired:
                    self._seq_alert_fired = True
                    self._alert_count += 1
                    self._emit(
                        "HEARTBEAT_LOSS_SEQ",
                        "CRITICAL",
                        {
                            "kind": "seq",
                            "incident_id": self._start_incident("seq"),
                            "incident_status": "firing",
                            "last_seq": self._last_seq,
                            "age_sec": round(age, 1),
                            "timeout_sec": self._seq_timeout,
                            # B1 取证字段（心跳冻结专项 SPEC §2-B1）
                            **self._freeze_evidence("seq"),
                        },
                    )

    def _check_ack(self) -> None:
        """ack 侧：检测引擎主循环是否 stall（不依赖 emitter）."""
        with self._lock:
            age = time.monotonic() - self._last_ack_ts
            if age > self._loop_timeout and not self._loop_alert_fired:
                self._loop_alert_fired = True
                self._alert_count += 1
                self._emit(
                    "HEARTBEAT_LOSS_LOOP",
                    "CRITICAL",
                    {
                        "kind": "loop",
                        "incident_id": self._start_incident("loop"),
                        "incident_status": "firing",
                        # B1：LOOP 侧此前缺该字段（SPEC §2-B1 要求回读 last_seq）
                        "last_seq": self._last_seq,
                        "age_sec": round(age, 1),
                        "timeout_sec": self._loop_timeout,
                        # B1 取证字段（心跳冻结专项 SPEC §2-B1）
                        **self._freeze_evidence("loop"),
                    },
                )

    # ── 冻结取证字段（B1，心跳冻结专项 SPEC §2） ─────────────────

    @staticmethod
    def _iso_wall(ts: float) -> str | None:
        """墙钟秒 → ISO-8601 字符串；不可表示时返回 ``None``。

        取证字段**绝不能反噬监控路径**：墙钟被回拨到不可格式化区间时降级为
        ``None``，而不是让 ``_check_heartbeat`` 抛异常。
        """
        try:
            return datetime.fromtimestamp(ts, UTC).isoformat(timespec="milliseconds")
        except (OverflowError, OSError, ValueError):
            return None

    def _freeze_evidence(self, kind: str) -> dict[str, Any]:
        """构造冻结事件的取证字段（调用方**必须持有** ``self._lock``）。

        口径（与 SPEC §2-B1 对齐）：
        - ``stall_started_at`` / ``stall_detected_at`` 用**墙钟**，只作取证展示；
          判定与告警边沿仍一律走 monotonic（PIM-01 语义不变）。
        - ``seq_age_sec`` 与 ``ack_age_sec`` **同时**给出 ⇒ 单条事件即可分辨
          「两侧同停 = 进程级冻结」与「单侧停 = 该侧线程/通道问题」
          （SPEC §1.2 的推论此前须交叉读两条事件才能得出）。
        - ``rss_mb`` 复用 ``_get_rss_mb``（读值未知时落 ``None`` 占位 + 一次性告警）。
        """
        now_mono = time.monotonic()
        rss = self._get_rss_mb()
        if kind == "seq":
            started_wall = self._last_seq_wall
            peer_age = now_mono - self._last_ack_ts
        else:
            started_wall = self._last_ack_wall
            peer_age = now_mono - self._last_seq_ts
        return {
            "stall_started_at": self._iso_wall(started_wall),
            "stall_detected_at": self._iso_wall(time.time()),
            "check_interval_sec": self._check_interval,
            # 读值未知 → None（JSON 安全占位，禁止把 Unknown 直透序列化）
            "rss_mb": None if is_unknown(rss) else round(rss, 1),
            "seq_age_sec": round(now_mono - self._last_seq_ts, 1),
            "ack_age_sec": round(now_mono - self._last_ack_ts, 1),
            "peer_age_sec": round(peer_age, 1),
            "thread_count": threading.active_count(),
            "baseline_threads": self._baseline_threads,
        }

    def _check_memory(self) -> None:
        """检测 RSS 内存是否超限."""
        if self._rss_limit <= 0:
            return
        rss = self._get_rss_mb()
        if is_unknown(rss):
            # exec-20260926: 读值未知 ≠ 未超限。旧实现折叠 0.0 ⇒ 守卫静默失效。
            # 边沿触发降级信号（WARN），避免每轮刷屏；RSS 可读后自动清除。
            with self._lock:
                if self._mem_unknown_fired:
                    return
                self._mem_unknown_fired = True
                self._alert_count += 1
            self._emit(
                "MEMORY_RSS_UNKNOWN",
                "WARN",
                {"limit_mb": self._rss_limit},
            )
            return
        if rss > self._rss_limit:
            with self._lock:
                if self._mem_alert_fired:
                    return
                self._mem_alert_fired = True
                self._mem_unknown_fired = False
                self._alert_count += 1
            self._emit(
                "MEMORY_LIMIT_EXCEEDED",
                "ERROR",
                {"rss_mb": round(rss, 1), "limit_mb": self._rss_limit},
            )
        else:
            with self._lock:
                self._mem_alert_fired = False
                self._mem_unknown_fired = False

    def _check_threads(self) -> None:
        """检测线程数突变."""
        if self._thread_jump_ratio <= 0 or self._baseline_threads <= 0:
            return
        current = threading.active_count()
        if current > self._baseline_threads * self._thread_jump_ratio:
            with self._lock:
                if self._thread_alert_fired:
                    return
                self._thread_alert_fired = True
                self._alert_count += 1
            self._emit(
                "THREAD_EXPLOSION",
                "WARN",
                {
                    "current_threads": current,
                    "baseline_threads": self._baseline_threads,
                    "ratio": round(current / self._baseline_threads, 1),
                },
            )
        else:
            with self._lock:
                self._thread_alert_fired = False

    def _get_rss_mb(self) -> float | Unknown:
        try:
            import psutil

            return psutil.Process().memory_info().rss / (1024 * 1024)
        except Exception as e:
            # 第八轮 G3 修复 + exec-20260926: 0.0 与「真实 RSS 为 0」不可区分,
            # 内存超限守卫从此永不触发且零信号。现返回 Unknown（读值未知）——
            # 消费点必须显式分派（``_check_memory`` 发降级信号），禁止静默当 0。
            if not self._rss_warn_logged:
                self._rss_warn_logged = True
                logger.warning(
                    "RSS 读取失败, 内存超限守卫降级为「读值未知」(此后不再重复告警): %s", e
                )
            return Unknown("rss unreadable")

    def _start_incident(self, kind: str) -> str:
        """创建或复用一个故障边沿的 incident_id（调用方持有 ``_lock``）。"""
        current = self._incidents.get(kind)
        if current is not None:
            return str(current["incident_id"])
        incident_id = f"pim-{kind}-{uuid.uuid4().hex}"
        self._incidents[kind] = {
            "incident_id": incident_id,
            "kind": kind,
            "status": "firing",
            "started_monotonic": time.monotonic(),
        }
        return incident_id

    def _resolve_incident(self, kind: str) -> None:
        """发射带原 ID 的恢复终态（调用方持有 ``_lock``）。"""
        incident = self._incidents.pop(kind, None)
        if incident is None:
            return
        duration = max(0.0, time.monotonic() - float(incident["started_monotonic"]))
        self._emit(
            "HEARTBEAT_RECOVERED",
            "INFO",
            {
                "kind": kind,
                "incident_id": incident["incident_id"],
                "incident_status": "resolved",
                "duration_sec": round(duration, 1),
            },
        )

    def _emit(self, event: str, severity: str, payload: dict) -> None:
        """发射审计事件（fail-safe）.

        R2F-401（2026-08-17）三通道：①emitter（dyn_audit JSONL）；
        ②logger——CRITICAL/ERROR→error / WARN→warning，告警必须在默认
        日志级别可见（emitter JSONL 生产零消费方不构成可观测性，修复前
        emitter=None 时连日志都没有）；③CRITICAL 级 send_alert（对齐
        RIC XF-006 口径，告警通道自身故障不得影响监控主链路）。
        """
        if self._emitter is not None:
            try:
                self._emitter.emit(
                    category="META",
                    event=event,
                    severity=severity,
                    payload=payload,
                )
            except Exception:
                logger.debug("process_integrity emit error", exc_info=True)
        if severity in ("CRITICAL", "ERROR"):
            logger.error("process_integrity %s [%s]: %s", event, severity, payload)
        elif severity == "WARN":
            logger.warning("process_integrity %s [%s]: %s", event, severity, payload)
        if severity == "CRITICAL":
            with contextlib.suppress(Exception):
                from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

                _send_alert(
                    title=f"进程完整性告警: {event}",
                    message=str(payload),
                    level="critical",
                    category="meta",
                )


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_monitor: ProcessIntegrityMonitor | None = None
_global_lock = threading.Lock()


def get_process_integrity_monitor(**kwargs: Any) -> ProcessIntegrityMonitor:
    """获取全局 ProcessIntegrityMonitor 单例.

    单例已存在时的 upsert 语义（2026-09-07 两处修复）：
    - ``emitter`` 仅在缺位时补挂：run_hft_engine 的 ack 注入点（无参）先于
      B20 启动点（带 emitter）执行，旧实现静默丢弃第二次调用的 emitter →
      心跳检测空转（P2）。
    - ``seq_timeout_sec`` / ``loop_timeout_sec`` 在**未启动**时应用：ack 注入
      点先建单例（默认 90/90），B20 启动点带 env 超时 kwargs 的调用若被
      静默忽略，MT_PIM_*_TIMEOUT_SEC 在生产主路径失效且启动日志虚报生效值
      （独立审计 blocker，2026-09-07）。监控已启动后不再改超时（避免运行中
      突变），kwargs 忽略。
    其余 kwargs 在单例已存在时忽略（保持幂等）。
    """
    global _global_monitor
    if _global_monitor is None:
        with _global_lock:
            if _global_monitor is None:
                _global_monitor = ProcessIntegrityMonitor(**kwargs)
                return _global_monitor
    mon = _global_monitor
    emitter = kwargs.get("emitter")
    if emitter is not None and mon._emitter is None:
        with _global_lock:
            if emitter is not None and mon._emitter is None:
                mon._emitter = emitter
    # 超时 upsert：仅在监控未启动时应用（B20 启动点晚于 ack 注入点建单例）
    if not mon._running:
        new_seq = kwargs.get("seq_timeout_sec")
        new_loop = kwargs.get("loop_timeout_sec")
        with mon._lock:
            if not mon._running:
                if isinstance(new_seq, (int, float)) and new_seq > 0:
                    mon._seq_timeout = float(new_seq)
                if isinstance(new_loop, (int, float)) and new_loop > 0:
                    mon._loop_timeout = float(new_loop)
    return mon


def reset_process_integrity_monitor_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_monitor
    with _global_lock:
        if _global_monitor is not None:
            _global_monitor.stop()
        _global_monitor = None


__all__ = [
    "ProcessIntegrityMonitor",
    "get_process_integrity_monitor",
    "reset_process_integrity_monitor_for_tests",
]
