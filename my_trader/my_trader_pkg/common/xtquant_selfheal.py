"""xtquant 行情数据自愈（launcher 侧监督决策，2026-12-03）。

## 事故背景（现场已确认）

本机 MiniQMT 装在 ``D:\\QMT``（进程 ``D:\\QMT\\bin\\XtMiniQmt.exe``，
userdata=``D:\\QMT\\userdata_mini``）。桌面壳启动 launcher 时 QMT 自动探测失败 ⇒
未注入 ``XTQUANT_USERDATA_DIR`` / ``XTQUANT_DATA_ENABLED=1`` ⇒ HFT 引擎以
「前置地址未配置」退出；人工设置这两个用户环境变量并重启后 engine online、
``quote.state=active/source=xtquant`` 恢复。另观察到交易时段 quote 会 stale。

## 本模块承载（决策/监督面；I/O 与协议面见 :mod:`common.xtquant_selfheal_io`）

1. **控制面轮询**：``<data>/xtquant/control.json``（data dir = ``MT_INTEL_DATA_DIR``，
   缺失则 ``terminal_state_root()/data/intel``）。``repair=true`` ⇒ 立即完整自愈
   （探测+持久化+必要时重启 engine）；``data_enabled`` 与当前不一致 ⇒ 更新 env
   （含持久化）并在引擎在线时重启。处理后原子回写 ``applied_at``，同一
   ``request_id`` 幂等不重复执行。
2. **状态文件**：每轮监督原子写 ``<data>/xtquant/selfheal_status.json``
   （schema 见 io 模块 :func:`build_selfheal_status`），刷新 ``checked_at`` /
   ``quote_state``；行情状态经 web ``/api/health`` 只读拉取（超时/失败记
   ``unknown``，不阻塞主循环）。
3. :class:`XtquantSelfHeal` 监督器：engine 子进程异常退出（returncode≠0 或启动即退）
   或**交易时段** quote stale（阈值默认 90s）⇒ 重新解析 qmt env 并重启 engine；
   有界 3 次、退避 2s/5s/10s，每次重启写日志与状态文件；引擎经 health 确认在线且
   稳定运行超过 60s 后清零重试计数。非交易时段 stale 不重启（保守）；交易时段判定失败同保守处理。
   重启调度**非阻塞**（主循环每拍只推进判定，不用 ``sleep`` 拖住 Web 监督）。

## 安全边界（不得改变）

本模块只处理**行情数据通道环境变量**（userdata/数据开关），不触碰实盘门控：
launcher 仍逐次强制 ``MT_LIVE_TRADING_ALLOW`` / ``XTQUANT_ALLOW_LIVE_TRADING`` /
``CTP_ALLOW_LIVE_TRADING`` 三置零（见 ``_start_hft_engine``），重启用同一份
``secure_env``（IPC 密钥单源）。``--skip-detect`` 语义保持：该模式下监督器不做
自动探测，只用已有环境变量重新解析，且不持久化用户环境变量。
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.xtquant_selfheal_io import (
    CONTROL_FILENAME,
    DEFAULT_HEALTH_TIMEOUT_SEC,
    DEFAULT_QUOTE_STALE_SEC,
    ENGINE_FAILED,
    ENGINE_RESTARTING,
    ENGINE_STARTED,
    ENGINE_UNKNOWN,
    QUOTE_ACTIVE,
    QUOTE_NONE,
    QUOTE_STALE,
    QUOTE_UNKNOWN,
    STATUS_FILENAME,
    XTQUANT_DATA_ENABLED_ENV,
    XTQUANT_ONLY_ENV,
    XTQUANT_USERDATA_DIR_ENV,
    build_selfheal_status,
    fetch_health_payload,
    mark_control_applied,
    parse_control_request,
    parse_quote_state,
    persist_user_env,
    read_control,
    resolve_xtquant_state_dir,
    write_selfheal_status,
)

logger = logging.getLogger("hx.launcher")

# ── 监督参数（可参数化，默认值即契约；I/O 侧常量从 io 模块复用）──────────────
#: 连续自动重启上限（成功清零前）；达到后停止自动重启，等人工/控制面 repair。
DEFAULT_MAX_RESTARTS = 3
#: 第 1/2/3 次重启前的退避（秒）；次数更多时取末项。
DEFAULT_RESTART_BACKOFF_SEC: tuple[float, ...] = (2.0, 5.0, 10.0)
#: 控制面轮询间隔（秒）；契约要求 launcher 主监督循环每 2s 读一次 control.json。
DEFAULT_CONTROL_POLL_INTERVAL_SEC = 2.0
#: web health 轮询间隔（秒）；行情状态判定依据。
DEFAULT_HEALTH_POLL_INTERVAL_SEC = 2.0
#: 状态文件写盘间隔（秒）；launcher 主循环约 1s 一拍，事件性变更会立即强制写。
DEFAULT_STATUS_WRITE_INTERVAL_SEC = 1.0
#: 「启动即退」判定窗口（秒）：引擎在启动后该窗口内退出，即使 returncode=0 也算异常。
DEFAULT_ENGINE_STARTUP_GRACE_SEC = 10.0
#: 引擎经 health 确认在线且稳定运行达到该时长后清零重试计数（「成功后清零」）。
DEFAULT_HEALTHY_RESET_SEC = 60.0
#: 重启引擎后的行情恢复宽限（秒）：宽限内不因 stale 再次触发重启。
DEFAULT_QUOTE_RECOVERY_GRACE_SEC = 15.0


def is_trading_session_now() -> bool:
    """当前是否处于「应有行情」的交易时段（复用 market.trading_session 权威口径）。

    用 ``is_alert_hours``（交易日 + 09:15-11:35 / 12:55-15:05，覆盖集合竞价）；
    判定不可用时**保守返回 False** —— 即「非交易时段」⇒ 不因 quote stale 重启引擎。
    """
    trading = False
    try:
        from my_trader_pkg.market.trading_session import is_alert_hours

        trading = bool(is_alert_hours())
    except Exception as exc:  # 判定失败按非交易时段处理，绝不因判定故障重启引擎
        logger.warning("xtquant 自愈：交易时段判定不可用，按非交易时段保守处理: %s", exc)
    return trading


def resolve_data_enabled(env: Mapping[str, str] | None = None) -> bool:
    """当前数据开关口径：显式映射优先，否则读进程环境 ``XTQUANT_DATA_ENABLED``。"""
    if env is not None and XTQUANT_DATA_ENABLED_ENV in env:
        return str(env.get(XTQUANT_DATA_ENABLED_ENV) or "").strip() == "1"
    from my_trader_pkg.env_utils import env_str_raw

    return env_str_raw(XTQUANT_DATA_ENABLED_ENV).strip() == "1"


def _default_wall_now() -> datetime:
    """墙钟默认值（Asia/Shanghai，与仓内 ``now_cn`` 单源；带 tz 的 ISO 输出）。"""
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn()


class XtquantSelfHeal:
    """xtquant 数据自愈监督器（launcher 主线程每拍调用 :meth:`tick`）。

    **只做判定与调度，不做阻塞等待**：重启退避用单调时钟到点判定，主循环无需
    ``sleep``；控制面/health 轮询也按间隔门控。所有回调可注入，便于单测。

    线程模型：与 ``MiniQmtLaunch`` 相同，**只在 launcher 主线程调用**。
    """

    def __init__(
        self,
        *,
        resolve_engine_env: Callable[[], dict[str, str]],
        restart_engine: Callable[[dict[str, str]], bool],
        engine_alive: Callable[[], bool],
        data_dir: str | os.PathLike[str] | None = None,
        data_enabled: bool | None = None,
        health_url: str | None = None,
        quote_stale_sec: float = DEFAULT_QUOTE_STALE_SEC,
        max_restarts: int = DEFAULT_MAX_RESTARTS,
        restart_backoff_sec: Sequence[float] = DEFAULT_RESTART_BACKOFF_SEC,
        control_poll_interval_sec: float = DEFAULT_CONTROL_POLL_INTERVAL_SEC,
        health_poll_interval_sec: float = DEFAULT_HEALTH_POLL_INTERVAL_SEC,
        health_timeout_sec: float = DEFAULT_HEALTH_TIMEOUT_SEC,
        status_write_interval_sec: float = DEFAULT_STATUS_WRITE_INTERVAL_SEC,
        engine_startup_grace_sec: float = DEFAULT_ENGINE_STARTUP_GRACE_SEC,
        healthy_reset_sec: float = DEFAULT_HEALTHY_RESET_SEC,
        quote_recovery_grace_sec: float = DEFAULT_QUOTE_RECOVERY_GRACE_SEC,
        detect_enabled: bool = True,
        detect_userdata: Callable[[], str | None] | None = None,
        persist_user_env_fn: Callable[[Mapping[str, str]], bool] | None = None,
        health_fetch: Callable[..., dict[str, Any] | None] | None = None,
        trading_session: Callable[[], bool] | None = None,
        now: Callable[[], float] | None = None,
        wall_now: Callable[[], datetime] | None = None,
        logger_: logging.Logger | None = None,
    ) -> None:
        self._resolve_engine_env = resolve_engine_env
        self._restart_engine = restart_engine
        self._engine_alive_fn = engine_alive
        self._state_dir = resolve_xtquant_state_dir(data_dir)
        self._control_path = self._state_dir / CONTROL_FILENAME
        self._status_path = self._state_dir / STATUS_FILENAME
        self._data_enabled = (
            bool(data_enabled) if data_enabled is not None else resolve_data_enabled()
        )
        self._health_url = health_url
        self._quote_stale_sec = max(0.0, float(quote_stale_sec))
        self._max_restarts = max(0, int(max_restarts))
        self._restart_backoff_sec = tuple(max(0.0, float(item)) for item in restart_backoff_sec)
        self._control_poll_interval_sec = max(0.0, float(control_poll_interval_sec))
        self._health_poll_interval_sec = max(0.0, float(health_poll_interval_sec))
        self._health_timeout_sec = max(0.05, float(health_timeout_sec))
        self._status_write_interval_sec = max(0.0, float(status_write_interval_sec))
        self._engine_startup_grace_sec = max(0.0, float(engine_startup_grace_sec))
        self._healthy_reset_sec = max(0.0, float(healthy_reset_sec))
        self._quote_recovery_grace_sec = max(0.0, float(quote_recovery_grace_sec))
        # skip-detect 语义：不做候选兜底探测，也不持久化用户环境变量（只用已有 env）。
        self._detect_userdata = detect_userdata if detect_enabled else None
        self._persist_user_env = persist_user_env_fn if detect_enabled else None
        self._health_fetch: Callable[..., dict[str, Any] | None] = (
            health_fetch if health_fetch is not None else fetch_health_payload
        )
        self._trading_session: Callable[[], bool] = (
            trading_session if trading_session is not None else is_trading_session_now
        )
        self._now = now if now is not None else time.monotonic
        self._wall_now = wall_now if wall_now is not None else _default_wall_now
        self._logger = logger_ if logger_ is not None else logger
        # 状态面
        self._userdata_dir = ""
        self._engine_state = ENGINE_UNKNOWN
        self._quote_state = QUOTE_UNKNOWN
        self._quote_source = ""
        self._last_repair_at: str | None = None
        self._repair_count = 0
        self._last_error = ""
        self._budget_warned = False
        # 引擎观测面
        self._engine_alive_now = False
        self._engine_was_alive = False
        self._engine_started_at: float | None = None
        #: 当前进程最近一次 health 明确报告 engine.online=true；进程存活本身不算就绪。
        self._engine_ready = False
        # 调度面
        self._pending_restart_at: float | None = None
        self._pending_reason = ""
        self._quote_grace_until = 0.0
        self._last_control_poll: float | None = None
        self._last_health_poll: float | None = None
        self._last_status_write: float | None = None
        self._applied_request_id = ""
        self._dirty = True
        self._shutting_down = False

    # ── 公开接口 ────────────────────────────────────────────────────────

    @property
    def control_path(self) -> Path:
        return self._control_path

    @property
    def status_path(self) -> Path:
        return self._status_path

    def restart_pending(self) -> bool:
        """是否有已排定但未执行的重启（launcher 退出判定 / 关停用）。"""
        return self._pending_restart_at is not None

    def note_shutdown(self) -> None:
        """关停期：绝不再重启（避免「越关越多」）。"""
        self._shutting_down = True

    def snapshot(self) -> dict[str, Any]:
        """状态文件同款只读快照（不写盘，供诊断/测试）。"""
        return self._status_payload()

    def tick(self, engine_exit_code: int | None = None) -> dict[str, Any]:
        """推进一拍监督，返回本轮状态 payload（与状态文件同 schema）。

        Args:
            engine_exit_code: launcher 本拍观测到的引擎退出码；``None`` = 引擎未退出
                （可能运行中，也可能尚未启动）。同一退出事件只应传一次。
        """
        now = float(self._now())
        if self._shutting_down:
            return self._status_payload()
        self._observe_engine(engine_exit_code, now)
        self._refresh_quote_state(now)
        self._maybe_process_control(now)
        self._maybe_execute_restart(now)
        self._maybe_repair_stale_quote(now)
        self._maybe_reset_repair_budget(now)
        return self._publish_status(now)

    # ── 内部：引擎观测 ──────────────────────────────────────────────────

    def _engine_is_alive(self) -> bool:
        alive = False
        try:
            alive = bool(self._engine_alive_fn())
        except Exception as exc:  # 判活失败按「未存活」推进：下拍会重试
            self._logger.debug("xtquant 自愈：引擎判活失败（按未存活处理）: %s", exc)
        return alive

    def _observe_engine(self, exit_code: int | None, now: float) -> None:
        alive = self._engine_is_alive()
        self._engine_alive_now = alive
        if alive:
            if not self._engine_was_alive:
                self._engine_started_at = now
                self._engine_ready = False
                self._quote_grace_until = now + self._quote_recovery_grace_sec
                self._logger.info("xtquant 自愈：HFT 引擎进程在线，等待 health 确认就绪")
                self._dirty = True
            self._engine_was_alive = True
            if self._engine_state != ENGINE_STARTED:
                self._engine_state = ENGINE_STARTED
                self._dirty = True
        else:
            self._engine_was_alive = False
            self._engine_ready = False
            if self._engine_state == ENGINE_STARTED:
                self._engine_state = ENGINE_FAILED
                self._dirty = True
        if exit_code is None:
            return
        abnormal = self._is_abnormal_exit(exit_code, now)
        self._engine_started_at = None
        self._engine_was_alive = False
        self._engine_state = ENGINE_FAILED
        self._dirty = True
        if abnormal:
            self._logger.warning(
                "xtquant 自愈：HFT 引擎异常退出（returncode=%s），尝试自动重启", exit_code
            )
            self._request_restart(f"engine_exit:{exit_code}", now)
        else:
            self._logger.info(
                "xtquant 自愈：HFT 引擎正常退出（returncode=%s），不自动重启", exit_code
            )

    def _is_abnormal_exit(self, exit_code: int, now: float) -> bool:
        """异常退出 = returncode≠0，或「启动即退」（存活观察不足 grace 窗口）。"""
        if exit_code != 0:
            return True
        if self._engine_started_at is None:
            return True
        return (now - self._engine_started_at) <= self._engine_startup_grace_sec

    # ── 内部：行情状态 ──────────────────────────────────────────────────

    def _refresh_quote_state(self, now: float) -> None:
        if not self._engine_alive_now:
            self._engine_ready = False
            self._quote_state = QUOTE_NONE
            self._quote_source = ""
            return
        if self._health_url is None:
            self._engine_ready = False
            self._quote_state = QUOTE_UNKNOWN
            self._quote_source = ""
            return
        if (
            self._last_health_poll is not None
            and now - self._last_health_poll < self._health_poll_interval_sec
        ):
            return
        self._last_health_poll = now
        try:
            payload = self._health_fetch(self._health_url, timeout=self._health_timeout_sec)
        except Exception as exc:  # 只读探测：拉取回调异常同样降级 unknown，不阻塞主循环
            self._logger.debug("xtquant 自愈：web health 拉取异常（行情状态记 unknown）: %s", exc)
            payload = None
        engine = payload.get("engine") if isinstance(payload, Mapping) else None
        self._engine_ready = bool(isinstance(engine, Mapping) and engine.get("online") is True)
        state, source = parse_quote_state(payload, self._quote_stale_sec)
        if state != self._quote_state or source != self._quote_source:
            self._dirty = True
        self._quote_state = state
        self._quote_source = source

    # ── 内部：控制面 ────────────────────────────────────────────────────

    def _maybe_process_control(self, now: float) -> None:
        if (
            self._last_control_poll is not None
            and now - self._last_control_poll < self._control_poll_interval_sec
        ):
            return
        self._last_control_poll = now
        payload = read_control(self._control_path)
        if payload is None:
            return
        request = parse_control_request(payload)
        if request is None:
            return
        if request.request_id == self._applied_request_id:
            return
        if payload.get("applied_at"):
            self._applied_request_id = request.request_id
            self._logger.debug(
                "xtquant 自愈：控制面请求 %s 已有 applied_at，跳过", request.request_id
            )
            return
        actions: list[str] = []
        try:
            if request.repair:
                actions.append(self._handle_repair_request(now))
            if request.data_enabled is not None and request.data_enabled != self._data_enabled:
                actions.append(self._handle_data_enabled(request.data_enabled, now))
            action_text = "+".join(actions) if actions else "noop"
        except Exception as exc:  # 控制面动作异常不得掀翻 launcher 主循环
            action_text = f"error:{type(exc).__name__}"
            self._last_error = f"control:{type(exc).__name__}:{exc}"
            self._logger.warning(
                "xtquant 自愈：控制面请求 %s 执行异常（已留痕并回执）: %s",
                request.request_id,
                exc,
                exc_info=True,
            )
            self._dirty = True
        self._applied_request_id = request.request_id
        self._logger.info(
            "xtquant 自愈：控制面请求 %s 已处理（action=%s）", request.request_id, action_text
        )
        mark_control_applied(
            self._control_path,
            payload,
            applied_at=self._now_iso(),
            action=action_text,
        )
        self._dirty = True

    def _handle_repair_request(self, now: float) -> str:
        """``repair=true``：立即执行一次完整自愈（探测+持久化+必要时重启）。"""
        # 操作员显式自愈：重置自动重启预算（否则「预算耗尽」会让人工修复无法落地）。
        self._repair_count = 0
        self._budget_warned = False
        env = self._refresh_environment()
        if not env:
            self._last_error = "control_repair:no_xtquant_env"
            self._logger.error(
                "xtquant 自愈：repair 请求未能解析到 xtquant 环境（userdata/数据开关），跳过重启"
            )
            self._dirty = True
            return "repair:no_env"
        if self._engine_alive_now:
            if self._quote_state == QUOTE_STALE:
                self._logger.warning("xtquant 自愈：repair 请求 + 交易时段行情断流，重启引擎")
                self._request_restart("control_repair", now, immediate=True)
                return "repair:restart"
            self._logger.info("xtquant 自愈：repair 请求已刷新环境；引擎在线且行情未断流，不重启")
            return "repair:env_refreshed"
        self._logger.warning("xtquant 自愈：repair 请求 + 引擎不在线，立即重启引擎")
        self._request_restart("control_repair", now, immediate=True)
        return "repair:restart"

    def _handle_data_enabled(self, requested: bool, now: float) -> str:
        """``data_enabled`` 与当前不一致：更新 env（含持久化），引擎在线时重启生效。"""
        self._data_enabled = requested
        flag = "1" if requested else "0"
        persisted = False
        if self._persist_user_env is not None:
            try:
                persisted = bool(self._persist_user_env({XTQUANT_DATA_ENABLED_ENV: flag}))
            except Exception as exc:  # 持久化失败仅告警，不改本次运行语义
                self._logger.warning(
                    "xtquant 自愈：持久化 XTQUANT_DATA_ENABLED=%s 失败（仅告警）: %s", flag, exc
                )
                persisted = False
        else:
            self._logger.info("xtquant 自愈：--skip-detect 下不做用户环境变量持久化")
        self._logger.info("xtquant 自愈：data_enabled 切换为 %s（持久化=%s）", requested, persisted)
        self._dirty = True
        if self._engine_alive_now:
            self._request_restart(f"data_enabled={flag}", now, immediate=True)
            return f"data_enabled={flag}:restart"
        return f"data_enabled={flag}:env_only"

    # ── 内部：重启调度 ──────────────────────────────────────────────────

    def _backoff_delay(self, index: int) -> float:
        if not self._restart_backoff_sec:
            return 0.0
        return float(self._restart_backoff_sec[min(index, len(self._restart_backoff_sec) - 1)])

    def _request_restart(
        self,
        reason: str,
        now: float,
        *,
        immediate: bool = False,
        reset_budget: bool = False,
    ) -> bool:
        """排定一次引擎重启（非阻塞：到点由 :meth:`_maybe_execute_restart` 执行）。"""
        if self._shutting_down:
            return False
        if reset_budget:
            self._repair_count = 0
            self._budget_warned = False
        if self._pending_restart_at is not None and not immediate:
            return False
        if self._repair_count >= self._max_restarts:
            self._note_budget_exhausted(reason)
            return False
        delay = 0.0 if immediate else self._backoff_delay(self._repair_count)
        self._pending_restart_at = now + delay
        self._pending_reason = reason
        self._engine_state = ENGINE_RESTARTING
        self._dirty = True
        self._logger.warning(
            "xtquant 自愈：排定重启 HFT 引擎（原因=%s，退避 %.0fs，已重启 %s/%s 次）",
            reason,
            delay,
            self._repair_count,
            self._max_restarts,
        )
        return True

    def _note_budget_exhausted(self, reason: str) -> None:
        self._engine_state = ENGINE_FAILED
        self._last_error = f"{reason}:restart_budget_exhausted"
        self._dirty = True
        if not self._budget_warned:
            self._budget_warned = True
            self._logger.error(
                "xtquant 自愈：自动重启已达上限 %s 次，停止自动重启（最近原因=%s）；"
                "请检查 MiniQMT/环境变量后经控制面 repair 请求人工恢复",
                self._max_restarts,
                reason,
            )

    def _maybe_execute_restart(self, now: float) -> bool:
        if self._pending_restart_at is None or now < self._pending_restart_at:
            return False
        self._pending_restart_at = None
        reason = self._pending_reason
        self._pending_reason = ""
        return self._execute_restart(reason, now)

    def _refresh_environment(self) -> dict[str, str]:
        """重新解析 qmt env + 候选兜底探测 + best-effort 持久化。"""
        env: dict[str, str] = {}
        try:
            resolved = self._resolve_engine_env()
        except Exception as exc:
            resolved = {}
            self._last_error = f"resolve_engine_env:{type(exc).__name__}"
            self._logger.error("xtquant 自愈：重新解析 QMT 环境失败（继续尝试候选兜底）: %s", exc)
        if isinstance(resolved, Mapping):
            for key, value in resolved.items():
                text = str(value or "").strip()
                if text:
                    env[str(key)] = text
        detected = ""
        if self._detect_userdata is not None:
            try:
                detected = str(self._detect_userdata() or "").strip()
            except Exception as exc:
                self._logger.warning("xtquant 自愈：userdata_mini 兜底探测失败（忽略）: %s", exc)
        if detected:
            self._userdata_dir = detected
            env.setdefault(XTQUANT_USERDATA_DIR_ENV, detected)
            env.setdefault(XTQUANT_DATA_ENABLED_ENV, "1")
            env.setdefault(XTQUANT_ONLY_ENV, "1")
            if self._persist_user_env is not None:
                persisted = False
                try:
                    persisted = bool(
                        self._persist_user_env(
                            {
                                XTQUANT_USERDATA_DIR_ENV: detected,
                                XTQUANT_DATA_ENABLED_ENV: "1",
                            }
                        )
                    )
                except Exception as exc:  # 持久化失败仅告警，不影响本次重启
                    self._logger.warning(
                        "xtquant 自愈：持久化用户环境变量失败（仅告警，不影响本次启动）: %s", exc
                    )
                if not persisted:
                    self._logger.warning(
                        "xtquant 自愈：userdata_mini 兜底命中 %s，但用户环境变量持久化未成功"
                        "（仅告警，不影响本次启动）",
                        detected,
                    )
        elif env.get(XTQUANT_USERDATA_DIR_ENV):
            self._userdata_dir = env[XTQUANT_USERDATA_DIR_ENV]
        env[XTQUANT_DATA_ENABLED_ENV] = "1" if self._data_enabled else "0"
        if env[XTQUANT_DATA_ENABLED_ENV] == "1" and not env.get(XTQUANT_ONLY_ENV):
            env[XTQUANT_ONLY_ENV] = "1"
        return env

    def _execute_restart(self, reason: str, now: float) -> bool:
        self._dirty = True
        # 重启后必须重新取得当前实例的 health 就绪证据，不能沿用重启前快照。
        self._engine_ready = False
        env = self._refresh_environment()
        if not env:
            self._repair_count += 1
            self._engine_state = ENGINE_FAILED
            self._last_error = f"{reason}:no_xtquant_env"
            self._logger.error(
                "xtquant 自愈：第 %s/%s 次重启前未能解析到 xtquant 环境，跳过本次重启",
                self._repair_count,
                self._max_restarts,
            )
            return False
        started = False
        try:
            started = bool(self._restart_engine(env))
        except Exception as exc:
            self._last_error = f"{reason}:restart_failed:{type(exc).__name__}"
            self._logger.exception("xtquant 自愈：重启 HFT 引擎时异常")
        else:
            if not started:
                self._last_error = f"{reason}:spawn_failed"
        self._repair_count += 1
        if started:
            self._last_repair_at = self._now_iso()
            self._engine_state = ENGINE_RESTARTING
            self._quote_grace_until = now + self._quote_recovery_grace_sec
            self._logger.warning(
                "xtquant 自愈：第 %s/%s 次重启 HFT 引擎已发起（原因=%s）",
                self._repair_count,
                self._max_restarts,
                reason,
            )
        else:
            self._engine_state = ENGINE_FAILED
            self._logger.error(
                "xtquant 自愈：第 %s/%s 次重启 HFT 引擎失败（原因=%s）",
                self._repair_count,
                self._max_restarts,
                reason,
            )
        return started

    # ── 内部：交易时段 stale 判定 / 计数清零 ────────────────────────────

    def _maybe_repair_stale_quote(self, now: float) -> None:
        if self._pending_restart_at is not None:
            return
        if self._quote_state != QUOTE_STALE:
            return
        if not self._data_enabled or not self._engine_alive_now:
            return
        if now < self._quote_grace_until:
            return
        trading = False
        try:
            trading = bool(self._trading_session())
        except Exception as exc:
            self._logger.warning(
                "xtquant 自愈：交易时段判定异常，按非交易时段保守处理（不因 stale 重启）: %s", exc
            )
            trading = False
        if not trading:
            self._logger.debug("xtquant 自愈：非交易时段行情 stale，不重启引擎（保守）")
            return
        if self._repair_count >= self._max_restarts:
            self._note_budget_exhausted("quote_stale")
            return
        self._logger.warning(
            "xtquant 自愈：交易时段行情断流（阈值 %.0fs），准备重启引擎", self._quote_stale_sec
        )
        self._request_restart("quote_stale", now)
        self._maybe_execute_restart(now)

    def _maybe_reset_repair_budget(self, now: float) -> None:
        if self._repair_count <= 0 or not self._engine_alive_now or not self._engine_ready:
            return
        if self._engine_started_at is None:
            return
        if now - self._engine_started_at < self._healthy_reset_sec:
            return
        self._logger.info(
            "xtquant 自愈：引擎已稳定运行，清零重试计数（之前累计 %s 次）", self._repair_count
        )
        self._repair_count = 0
        self._budget_warned = False

    # ── 内部：状态发布 ──────────────────────────────────────────────────

    def _now_iso(self) -> str:
        return self._wall_now().isoformat(timespec="seconds")

    def _status_payload(self) -> dict[str, Any]:
        return build_selfheal_status(
            checked_at=self._now_iso(),
            data_enabled=self._data_enabled,
            userdata_dir=self._userdata_dir,
            engine_state=self._engine_state,
            quote_state=self._quote_state,
            quote_source=self._quote_source,
            last_repair_at=self._last_repair_at,
            repair_count=self._repair_count,
            last_error=self._last_error,
        )

    def _publish_status(self, now: float) -> dict[str, Any]:
        payload = self._status_payload()
        if self._last_status_write is None or self._dirty:
            should_write = True
        else:
            interval = self._status_write_interval_sec
            should_write = interval <= 0 or (now - self._last_status_write) >= interval
        if should_write:
            write_selfheal_status(self._status_path, payload)
            self._last_status_write = now
            self._dirty = False
        return payload


__all__ = [
    "DEFAULT_CONTROL_POLL_INTERVAL_SEC",
    "DEFAULT_ENGINE_STARTUP_GRACE_SEC",
    "DEFAULT_HEALTHY_RESET_SEC",
    "DEFAULT_HEALTH_POLL_INTERVAL_SEC",
    "DEFAULT_HEALTH_TIMEOUT_SEC",
    "DEFAULT_MAX_RESTARTS",
    "DEFAULT_QUOTE_RECOVERY_GRACE_SEC",
    "DEFAULT_QUOTE_STALE_SEC",
    "DEFAULT_RESTART_BACKOFF_SEC",
    "DEFAULT_STATUS_WRITE_INTERVAL_SEC",
    "ENGINE_FAILED",
    "ENGINE_RESTARTING",
    "ENGINE_STARTED",
    "ENGINE_UNKNOWN",
    "QUOTE_ACTIVE",
    "QUOTE_NONE",
    "QUOTE_STALE",
    "QUOTE_UNKNOWN",
    "XtquantSelfHeal",
    "build_selfheal_status",
    "fetch_health_payload",
    "is_trading_session_now",
    "mark_control_applied",
    "parse_control_request",
    "parse_quote_state",
    "persist_user_env",
    "read_control",
    "resolve_data_enabled",
    "resolve_xtquant_state_dir",
    "write_selfheal_status",
]
