"""华鑫柜台熔断器——状态机实现.

支持三种状态：CLOSED（正常）、OPEN（熔断）、HALF_OPEN（试探恢复）.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from enum import Enum

logger = logging.getLogger(__name__)


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    """熔断器状态机.

    状态转换:
        CLOSED ──(失败次数>=阈值 或 失败率>=阈值)──▶ OPEN
        OPEN   ──(超时)──────────────────────────▶ HALF_OPEN
        HALF_OPEN ──(试探成功)───────────────────▶ CLOSED
        HALF_OPEN ──(试探失败)───────────────────▶ OPEN

    Parameters
    ----------
    name : str
        熔断器名称（用于日志/监控标识）.
    failure_threshold : int
        窗口内绝对失败次数阈值，触发 OPEN.
    failure_window_seconds : float
        失败计数滑动窗口长度（秒）.
    recovery_timeout : float
        OPEN 状态持续多久后转入 HALF_OPEN（秒）.
    half_open_max_attempts : int
        HALF_OPEN 状态下最多允许的试探请求数.
    failure_rate_threshold : float | None
        失败率阈值（0.0~1.0），与 failure_threshold 配合使用.
        任一条件满足即触发 OPEN.None 表示仅使用绝对次数阈值.
    min_sample_size : int
        失败率计算的最小样本量，窗口内请求数不足时仅使用绝对次数阈值.
    """

    def __init__(
        self,
        name: str = "default",
        failure_threshold: int | None = None,
        failure_window_seconds: float | None = None,
        recovery_timeout: float | None = None,
        half_open_max_attempts: int | None = None,
        failure_rate_threshold: float | None = None,
        min_sample_size: int = 5,
    ) -> None:
        if failure_threshold is None:
            failure_threshold = self._read_config_int("failure_threshold", 5)
        if failure_window_seconds is None:
            failure_window_seconds = self._read_config_float("failure_window", 60.0)
        if recovery_timeout is None:
            recovery_timeout = self._read_config_float("recovery_timeout", 10.0)
        if half_open_max_attempts is None:
            half_open_max_attempts = self._read_config_int("half_open_max_attempts", 3)
        if failure_rate_threshold is None:
            failure_rate_threshold = self._read_config_float("failure_rate_threshold", 0.5)
        self._validate_parameters(
            failure_threshold=failure_threshold,
            failure_window_seconds=failure_window_seconds,
            recovery_timeout=recovery_timeout,
            half_open_max_attempts=half_open_max_attempts,
            failure_rate_threshold=failure_rate_threshold,
            min_sample_size=min_sample_size,
        )

        self.name = name
        self.state: CircuitState = CircuitState.CLOSED
        self.failure_threshold = failure_threshold
        self.failure_window_seconds = failure_window_seconds
        self.recovery_timeout = recovery_timeout
        self.half_open_max_attempts = half_open_max_attempts
        self.failure_rate_threshold = failure_rate_threshold
        self.min_sample_size = min_sample_size

        # A-05 修复（2026-05）：list → deque，头部移除从 O(n) 改 O(1)；
        # 滑动窗口（默认 60s）下高频请求时，原 list 头部 popleft 在 GC 抖动明显.
        self._request_history: deque[tuple[float, bool]] = deque()
        self._success_count: int = 0
        self._half_open_attempts: int = 0
        self._half_open_successes: int = 0
        self._half_open_entered_at: float = 0.0
        self._opened_at: float = 0.0

        self.last_success_time: float = 0.0
        self.last_failure_time: float = 0.0
        self.last_state_change_time: float = 0.0
        self._last_clean_time: float = 0.0

        self._clean_interval = self._resolve_clean_interval()

        self._lock = threading.RLock()

        self._half_open_success_threshold = self._resolve_half_open_success_threshold(
            half_open_max_attempts
        )

    # A-17 收敛 (2026-05-09): code 内部 key 名 → ConfigSchema 注册 key 名映射.
    # 旧 _read_config_int(key=..., ...) 查 ``circuit_breaker.{key}``, 但
    # ConfigSchema 注册的是 ``risk.circuit_breaker.{规范名}`` (不同前缀 + 部分
    # 名字也变), 导致 ConfigManager 路径永远命中 fallback (schema/yaml 配置
    # 无法生效). 本映射表把 code 局部 key 映射到 schema 权威 key.
    _SCHEMA_KEY_MAP: dict[str, str] = {
        "failure_threshold": "risk.circuit_breaker.failure_threshold",
        "failure_window": "risk.circuit_breaker.failure_window_seconds",
        "recovery_timeout": "risk.circuit_breaker.open_duration_seconds",
        "half_open_max_attempts": "risk.circuit_breaker.half_open_max_probes",
        "failure_rate_threshold": "risk.circuit_breaker.failure_rate_threshold",
        "clean_interval": "risk.circuit_breaker.clean_interval",
        "half_open_success_threshold": "risk.circuit_breaker.half_open_success_threshold",
    }

    @classmethod
    def _read_config_int(cls, key: str, fallback: int) -> int:
        # D-05 + A-17 收敛: 走 configs 权威源 + schema key 映射.
        from my_trader_pkg.configs import get_config

        cfg = get_config()
        schema_key = cls._SCHEMA_KEY_MAP.get(key, f"risk.circuit_breaker.{key}")
        val = cfg.get_int(schema_key, fallback)
        return max(1, val)

    @classmethod
    def _read_config_float(cls, key: str, fallback: float) -> float:
        # D-05 + A-17 收敛: 走 configs 权威源 + schema key 映射.
        from my_trader_pkg.configs import get_config

        cfg = get_config()
        schema_key = cls._SCHEMA_KEY_MAP.get(key, f"risk.circuit_breaker.{key}")
        val = cfg.get_float(schema_key, fallback)
        return max(0.0, val)

    @staticmethod
    def _validate_parameters(
        failure_threshold: int,
        failure_window_seconds: float,
        recovery_timeout: float,
        half_open_max_attempts: int,
        failure_rate_threshold: float | None,
        min_sample_size: int,
    ) -> None:
        if failure_threshold <= 0:
            raise ValueError(f"failure_threshold 必须为正整数，收到 {failure_threshold}")
        if failure_window_seconds <= 0:
            raise ValueError(f"failure_window_seconds 必须为正数，收到 {failure_window_seconds}")
        if recovery_timeout <= 0:
            raise ValueError(f"recovery_timeout 必须为正数，收到 {recovery_timeout}")
        if half_open_max_attempts <= 0:
            raise ValueError(f"half_open_max_attempts 必须为正整数，收到 {half_open_max_attempts}")
        if failure_rate_threshold is not None and (
            failure_rate_threshold <= 0.0 or failure_rate_threshold > 1.0
        ):
            raise ValueError(
                f"failure_rate_threshold 必须在 (0.0, 1.0] 范围内，收到 {failure_rate_threshold}"
            )
        if min_sample_size <= 0:
            raise ValueError(f"min_sample_size 必须为正整数，收到 {min_sample_size}")

    @staticmethod
    def _resolve_clean_interval() -> float:
        # D-05 收敛 (2026-05-08): 走 configs 权威源 ``risk.circuit_breaker.clean_interval``.
        from my_trader_pkg.configs import get_config

        val = get_config().get_float("risk.circuit_breaker.clean_interval", 10.0)
        return max(1.0, min(3600.0, val))

    @staticmethod
    def _resolve_half_open_success_threshold(half_open_max_attempts: int) -> int:
        # D-05 收敛 (2026-05-08): 走 configs 权威源.
        # 仅当用户显式配置 (env / yaml / runtime override) 时才用之, 否则
        # 沿用动态默认 ``min(3, half_open_max_attempts)`` (旧版语义) — 避免
        # ``half_open_max_attempts=1`` 时被 schema 默认 3 覆盖, 无法关闭电路.
        from my_trader_pkg.configs import get_config

        cfg = get_config()
        key = "risk.circuit_breaker.half_open_success_threshold"
        if cfg.is_explicitly_configured(key):
            val = cfg.get_int(key, min(3, half_open_max_attempts))
        else:
            val = min(3, half_open_max_attempts)
        return max(1, val)

    # ── 属性 ──────────────────────────────────────────────────

    @property
    def success_count(self) -> int:
        return self._success_count

    @property
    def failure_count(self) -> int:
        with self._lock:
            return sum(1 for _, ok in self._request_history if not ok)

    @property
    def half_open_attempts(self) -> int:
        return self._half_open_attempts

    # ── 状态检查 ──────────────────────────────────────────────

    def is_open(self) -> bool:
        """返回 True 表示熔断器处于 OPEN（拒绝请求）状态.

        BUG-003 修复（2026-06-17 审计）：与 is_half_open() / allow_request() 对齐，
        若当前为 OPEN 且冷却期已过，自动迁移到 HALF_OPEN 并返回 False。
        旧实现是纯查询，导致冷却期满后 is_open() 永恒返回 True，熔断器无法自动恢复。
        """
        with self._lock:
            if self.state == CircuitState.OPEN:
                now = time.monotonic()
                if now - self._opened_at >= self.recovery_timeout:
                    self._transition_to(CircuitState.HALF_OPEN)
                    return False
                return True
            return False

    def is_closed(self) -> bool:
        """返回 True 表示熔断器处于 CLOSED（正常放行）状态."""
        with self._lock:
            return self.state == CircuitState.CLOSED

    def is_half_open(self) -> bool:
        """返回 True 表示熔断器处于 HALF_OPEN（试探恢复）状态.

        若当前为 OPEN 且冷却期已过，自动迁移到 HALF_OPEN.
        """
        with self._lock:
            if self.state == CircuitState.OPEN:
                now = time.monotonic()
                if now - self._opened_at >= self.recovery_timeout:
                    self._transition_to(CircuitState.HALF_OPEN)
                    return True
                return False
            return self.state == CircuitState.HALF_OPEN

    # ── 准入控制 ──────────────────────────────────────────────

    def allow_request(self) -> bool:
        """检查是否允许请求通过，必要时驱动状态迁移.

        Returns
        -------
        bool
            True 表示放行，False 表示被熔断拦截.
        """
        with self._lock:
            if self.state == CircuitState.CLOSED:
                self._clean_old_requests()
                return True

            if self.state == CircuitState.OPEN:
                now = time.monotonic()
                if now - self._opened_at >= self.recovery_timeout:
                    self._transition_to(CircuitState.HALF_OPEN)
                else:
                    return False

            if self.state == CircuitState.HALF_OPEN:
                if self._half_open_attempts >= self.half_open_max_attempts:
                    # HX-RISK-07（2026-08-16 预审）：配额耗尽且距进入 HALF_OPEN
                    # 已过 recovery_timeout → 重置试探计数再放一格。旧行为无任何
                    # 自愈路径（HALF_OPEN 不起算 recovery_timeout），探测结果未
                    # 回报（既无 record_success 也无 record_failure）时永久卡死
                    # 拒单，只能人工 reset()。entered_at<=0（状态被直接注入、未经
                    # _transition_to）按冷却未过保守阻断（fail-closed）。
                    now = time.monotonic()
                    if (
                        self._half_open_entered_at <= 0.0
                        or now - self._half_open_entered_at < self.recovery_timeout
                    ):
                        return False
                    self._half_open_attempts = 0
                    self._half_open_successes = 0
                    self._half_open_entered_at = now
                self._half_open_attempts += 1
                return True

            return False

    def try_acquire(self) -> bool:
        """尝试获取一次请求许可（与 :meth:`allow_request` 等价）.

        Returns
        -------
        bool
            True 表示放行，False 表示被熔断拦截.
        """
        return self.allow_request()

    def check_data_stream_loss(self, last_quote_time: float, timeout_seconds: float = 5.0) -> bool:
        """检查数据流是否丢失并记录.

        Parameters
        ----------
        last_quote_time : float
            最后收到行情的时间戳（monotonic seconds）.
        timeout_seconds : float
            数据流超时阈值（秒）.

        Returns
        -------
        bool
            True 表示确认数据流丢失.
        """
        with self._lock:
            if last_quote_time <= 0:
                return False
            gap = time.monotonic() - last_quote_time
            lost = gap > timeout_seconds
            if lost:
                self.record_failure()
            return lost

    # ── 结果记录 ──────────────────────────────────────────────

    def record_success(self) -> None:
        """记录一次成功的请求."""
        with self._lock:
            now_mono = time.monotonic()
            self._request_history.append((now_mono, True))
            self._success_count += 1
            self.last_success_time = time.time()
            # HX-RISK-08（2026-08-16 预审）：节流清理与 allow_request 的 CLOSED
            # 路径对齐 —— 旧实现只在 record_failure / allow_request 清理，只撤单
            # 成功、无新下单时 _request_history 无界增长（内存 + O(n) 遍历成本）。
            self._clean_old_requests()

            if self.state == CircuitState.HALF_OPEN:
                self._half_open_successes += 1
                if self._half_open_successes >= self._half_open_success_threshold:
                    self._transition_to(CircuitState.CLOSED)
                    self._request_history.clear()
                    self._success_count = 0
                    self._half_open_attempts = 0
                    self._half_open_successes = 0
                    self._opened_at = 0.0

    def record_failure(self) -> None:
        """记录一次失败的请求，可能触发状态转换."""
        with self._lock:
            now_mono = time.monotonic()
            self._request_history.append((now_mono, False))
            self.last_failure_time = time.time()

            if self.state == CircuitState.HALF_OPEN:
                self._transition_to(CircuitState.OPEN)
                self._opened_at = now_mono
                return

            if self.state == CircuitState.CLOSED:
                # audit/#275 M-01: 默认 _clean_old_requests 被 10s 节流, 9s 内连续失败时
                # 旧失败仍计入 failure_count → 误熔断 (与 get_status 已用 force=True 的口径
                # 对齐, 也对齐 failure_count property 实时计算窗口内失败数的语义).
                self._clean_old_requests(force=True)
                fc = self.failure_count

                if fc >= self.failure_threshold:
                    self._transition_to(CircuitState.OPEN)
                    self._opened_at = now_mono
                    return

                if (
                    self.failure_rate_threshold is not None
                    and len(self._request_history) >= self.min_sample_size
                ):
                    rate = fc / len(self._request_history)
                    if rate >= self.failure_rate_threshold:
                        self._transition_to(CircuitState.OPEN)
                        self._opened_at = now_mono

    # ── 内部方法 ──────────────────────────────────────────────

    def _clean_old_requests(self, force: bool = False) -> None:
        """清理滑动窗口之外的过期请求记录，并重算 _success_count.

        A-05 修复（2026-05）：deque 头部 popleft，O(n) → O(过期数).
        旧实现重新构造 list 推算，每次都 O(n) 内存分配 + 遍历.

        Parameters
        ----------
        force : bool
            为 True 时强制清理（忽略 _clean_interval）.
            为 False 时仅在距上次清理超过 _clean_interval 时才执行.
        """
        now = time.monotonic()
        if not force and now - self._last_clean_time < self._clean_interval:
            return
        cutoff = now - self.failure_window_seconds
        # A-05：从队首 popleft 直到首项不过期
        history = self._request_history
        while history and history[0][0] < cutoff:
            history.popleft()
        self._success_count = sum(1 for _, ok in history if ok)
        self._last_clean_time = now

    def _transition_to(self, new_state: CircuitState) -> None:
        """执行状态迁移并记录日志."""
        old = self.state
        self.state = new_state
        self.last_state_change_time = time.time()
        if old != new_state:
            logger.info("CircuitBreaker[%s]: %s → %s", self.name, old, new_state)
        if old == CircuitState.OPEN and new_state == CircuitState.HALF_OPEN:
            self._request_history.clear()
            self._success_count = 0
            self._half_open_attempts = 0
            self._half_open_successes = 0
            # HX-RISK-07：记录进入 HALF_OPEN 的时刻，供配额耗尽后的冷却自愈判定
            self._half_open_entered_at = time.monotonic()

    # ── 管理接口 ──────────────────────────────────────────────

    # ── 快照接口（R8 工程债三项设计稿 §1，wiring 的 get_state/set_state 对） ──

    def get_state(self) -> dict:
        """捕获重启后不可重建的易失态（JSON-able）.

        monotonic 时基字段（``_opened_at`` / ``_half_open_entered_at`` /
        ``_request_history`` 时间戳）一律转为「年龄」（now - t）：monotonic
        跨进程无意义，直接存绝对值重启后会得到垃圾到期点。
        静态参数（threshold/window/timeout 等 configs 来源）不入快照。
        """
        with self._lock:
            now_mono = time.monotonic()
            return {
                "schema": "circuit_breaker.v1",
                "state": self.state.value,
                "opened_at_age_sec": round(now_mono - self._opened_at, 3)
                if self._opened_at > 0
                else None,
                "half_open_entered_at_age_sec": round(now_mono - self._half_open_entered_at, 3)
                if self._half_open_entered_at > 0
                else None,
                "request_history": [
                    [round(now_mono - ts, 3), ok] for ts, ok in self._request_history
                ],
                "success_count": self._success_count,
                "half_open_attempts": self._half_open_attempts,
                "half_open_successes": self._half_open_successes,
                "last_success_time": self.last_success_time,
                "last_failure_time": self.last_failure_time,
            }

    def set_state(self, data: dict) -> None:
        """恢复快照。资金安全红线（设计稿 §1.3）：**恢复为 OPEN，不恢复为 CLOSED**.

        - 快照相位=OPEN → 恢复 OPEN 并按 ``opened_at_age_sec`` 重算到期点
          （保留剩余冷却；禁止重启洗熔断——重启窗口变相绕过熔断）；
        - 快照相位=HALF_OPEN → 恢复 HALF_OPEN 试探进度（比 CLOSED 保守）；
        - 快照相位=CLOSED → 合法恢复（快照时刻确实健康），历史照常恢复；
        - 快照损坏/缺字段/反序列化失败 → **fail-closed 恢复为 OPEN（全新
          冷却）**，本方法不 raise（自愈到安全态，与 restore_all fail-safe
          契约一致；异常由告警日志暴露）。
        """
        now_mono = time.monotonic()
        with self._lock:
            try:
                phase = CircuitState(str(data["state"]))
                history = deque(
                    (now_mono - float(age), bool(ok))
                    for age, ok in (data.get("request_history") or [])
                )
                opened_age = data.get("opened_at_age_sec")
                entered_age = data.get("half_open_entered_at_age_sec")
                opened = (
                    now_mono - float(opened_age)
                    if phase == CircuitState.OPEN
                    and isinstance(opened_age, (int, float))
                    and opened_age >= 0
                    else (now_mono if phase == CircuitState.OPEN else 0.0)
                )
                entered = (
                    now_mono - float(entered_age)
                    if phase == CircuitState.HALF_OPEN
                    and isinstance(entered_age, (int, float))
                    and entered_age >= 0
                    else (now_mono if phase == CircuitState.HALF_OPEN else 0.0)
                )
                success_count = int(data.get("success_count", 0))
                attempts = int(data.get("half_open_attempts", 0))
                successes = int(data.get("half_open_successes", 0))
                last_ok = float(data.get("last_success_time", 0.0) or 0.0)
                last_fail = float(data.get("last_failure_time", 0.0) or 0.0)
            except Exception:
                logger.error(
                    "CircuitBreaker[%s].set_state 快照损坏，fail-closed 恢复为 OPEN: %r",
                    self.name,
                    data,
                )
                self._transition_to(CircuitState.OPEN)
                self._opened_at = now_mono
                return

            old = self.state
            self.state = phase
            self._opened_at = opened
            self._half_open_entered_at = entered
            self._request_history = history
            self._success_count = success_count
            self._half_open_attempts = attempts
            self._half_open_successes = successes
            self.last_success_time = last_ok
            self.last_failure_time = last_fail
            if old != phase:
                logger.info("CircuitBreaker[%s]: 快照恢复 %s → %s", self.name, old, phase)

    def reset(self) -> None:
        """重置熔断器到 CLOSED 状态，清空所有计数和历史."""
        with self._lock:
            self._transition_to(CircuitState.CLOSED)
            self._request_history.clear()
            self._success_count = 0
            self._half_open_attempts = 0
            self._half_open_successes = 0
            self._half_open_entered_at = 0.0
            self._opened_at = 0.0
            self.last_success_time = 0.0
            self.last_failure_time = 0.0
            self._last_clean_time = 0.0

    # ── 状态查询 ──────────────────────────────────────────────

    def get_status(self) -> dict:
        """获取熔断器当前状态摘要（用于监控/诊断）."""
        with self._lock:
            self._clean_old_requests(force=True)
            total = len(self._request_history)
            fc = sum(1 for _, ok in self._request_history if not ok)
            return {
                "name": self.name,
                "state": self.state,
                "failure_count": fc,
                "success_count": self._success_count,
                "failure_rate": fc / total if total > 0 else 0.0,
                "half_open_attempts": self._half_open_attempts,
                "half_open_successes": self._half_open_successes,
                "failure_threshold": self.failure_threshold,
                "failure_rate_threshold": self.failure_rate_threshold,
                "min_sample_size": self.min_sample_size,
                "request_history_size": total,
                "window_size_seconds": self.failure_window_seconds,
                "last_state_change_time": self.last_state_change_time
                if self.last_state_change_time > 0
                else None,
                "opened_at": self._opened_at if self._opened_at > 0 else None,
                "last_success_time": self.last_success_time if self.last_success_time > 0 else None,
                "last_failure_time": self.last_failure_time if self.last_failure_time > 0 else None,
            }


_CB: CircuitBreaker | None = None
_CB_LOCK = threading.Lock()
# R-12 修复（2026-05-08 review）：诊断字段，记录全局 _CB 首次被使用的栈帧。
# 用于排查"为什么 ctx.circuit_breaker 仍是 None 后我们 fallback 到了全局"。
_CB_FIRST_FALLBACK_INFO: dict | None = None


def get_circuit_breaker() -> CircuitBreaker:
    """获取熔断器实例（per-account 优先，全局 fallback 仅供启动期/兼容旧路径）.

    R-12 设计语义（2026-05-08 review）::

        每个 HuaxinExecutionClient 在 __init__ 时已创建专属 CircuitBreaker
        （execution.py:594, name=account），生产热路径都直接读 client._circuit_breaker。
        本函数仅有两类合法用例：
          1. engine_assembly 启动期一次性把全局 _CB 注入 ctx.circuit_breaker；
          2. 测试代码（fixture 通过 monkeypatch 替换全局）。
        生产代码若误从 hot path 调本函数，多账户场景下失败率会污染同一实例 →
        **必须警惕**。设 ``MT_RISK_REQUIRE_PER_ACCOUNT_CB=1`` 时，从非启动期/非测试
        线程调用 fallback 路径直接 RuntimeError；默认仅记录首次 fallback 调用栈
        + Prometheus 计数，便于灰度阶段把潜在误用全部捞出来再升级强约束。

    Engine 启动期多线程首访（行情线程 + 交易线程同时探测）会绕过 ``if None``
    检查并各自 new 一份，导致 ``record_failure`` / ``record_success`` 写到不
    同实例上 → 失败率永远不到阈值 → 熔断永不触发.加双重检查锁修复.

    G-07 修复（2026-05）：移除 ``except: pass`` 静默吞噬初始化异常.
    旧实现一旦 CircuitBreaker() 构造失败（如配置非法、依赖缺失），异常被
    silent 吞掉后 if _CB is None 重建，失败原因永远不暴露；新策略：
    任何构造异常立刻 raise，让启动期 fail-fast.
    """
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    ctx_cb = getattr(ctx, "circuit_breaker", None) if ctx is not None else None
    if ctx_cb is not None:
        return ctx_cb

    if ctx is not None and ctx_cb is None:
        logger.warning(
            "[R-12] ctx 存在但 ctx.circuit_breaker 为 None，将 fallback 到全局 _CB；"
            "通常意味着 engine_assembly 尚未完成注入或 per-account CB 未初始化。"
            "thread=%s",
            threading.current_thread().name,
        )

    # R-12 fallback path：若环境强制要求 per-account CB，禁止落到全局
    # D-05 收敛 (2026-05-08): 走 configs 权威源.
    from my_trader_pkg.configs import get_config

    require_per_account = get_config().get_bool("risk.circuit_breaker.require_per_account", False)
    if require_per_account:
        raise RuntimeError(
            "[R-12] MT_RISK_REQUIRE_PER_ACCOUNT_CB=1 但 ctx.circuit_breaker 未注入；"
            "拒绝退化到全局 _CB（多账户场景会污染失败率窗口）。"
            "请确认 engine_assembly 已先于本调用 set_engine_context()。"
        )

    global _CB, _CB_FIRST_FALLBACK_INFO
    if _CB is None:
        with _CB_LOCK:
            if _CB is None:
                _CB = CircuitBreaker(name="global-fallback")
                # 记录首次 fallback 来源 + Prometheus 计数（best-effort）
                import traceback

                _CB_FIRST_FALLBACK_INFO = {
                    "ts": time.time(),
                    "stack": "".join(traceback.format_stack(limit=8)),
                    "thread_name": threading.current_thread().name,
                }
                logger.warning(
                    "[R-12] 创建全局 fallback CircuitBreaker（name=global-fallback）；"
                    "若多账户共用本进程，per-account 隔离即失效。首次 fallback 调用栈已记入诊断："
                    " _CB_FIRST_FALLBACK_INFO['stack']。设 MT_RISK_REQUIRE_PER_ACCOUNT_CB=1 可强制 fail-fast.",
                )
                # A-26 收敛 (2026-05-09): 通过 metric_helper.get_registry()
                # 触达 metrics_server 单入口 (仅作 import 副作用 / hint, 不实际写数).
                try:
                    from my_trader_pkg.adapters.common.metric_helper import (
                        get_registry as _mh_get_registry,
                    )

                    _mh_get_registry()  # 触发 metrics_server 注册副作用
                except Exception:
                    logger.debug("metrics_server 注册副作用触发失败 (非关键)", exc_info=True)
    return _CB
