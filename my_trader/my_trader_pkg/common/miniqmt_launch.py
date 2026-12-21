"""Launcher 与 Web 共享本次启动的 MiniQMT 状态和重试请求。"""

from __future__ import annotations

import json
import logging
import subprocess
from collections.abc import Callable
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.engine_start_failure import record_engine_failure

MINIQMT_LAUNCH_DIR_ENV = "MT_MINIQMT_LAUNCH_DIR"
#: 自动探测轮数（2026-12-10 拉长）：覆盖 MiniQMT 冷启动至行情端口就绪（几十秒~分钟）。
#: 配 ``resolve_qmt_env_with_retry`` 的 ``delay_sec=10.0`` ⇒ 首次总等待约 5 分钟
#: （不含每轮 socket/探测耗时），有界不把启动失败变常驻阻塞；交易通道就绪由
#: 启动前的 ``_miniqmt_trader_ready`` 单独门控，不在本重试窗内。
DEFAULT_AUTO_ATTEMPTS = 30
MAX_MANUAL_RETRIES = 3
logger = logging.getLogger("hx.launcher")


class MiniQmtProbeError(RuntimeError):
    """最后一轮自动探测异常退出。"""


class MiniQmtTraderNotReady(RuntimeError):
    """MiniQMT 直连交易通道未就绪（账号未登录/未可订阅）。"""


def gate_miniqmt_trader(env: dict[str, str], account: str | None) -> None:
    """通道决策 + 直连就绪门控；未就绪抛 MiniQmtTraderNotReady，launcher 不 spawn。"""
    from my_trader_pkg._launcher_env import _miniqmt_trader_ready, apply_engine_channel_env

    xt_account = apply_engine_channel_env(env, account)
    if xt_account and not _miniqmt_trader_ready(env, xt_account):
        raise MiniQmtTraderNotReady(
            "MiniQMT 交易通道尚未就绪，本次不启动引擎；Web 照常可用，登录后重试。"
        )


class LaunchState(StrEnum):
    STATUS_UNAVAILABLE = "status_unavailable"
    PROBING = "probing"
    NOT_READY = "not_ready"
    PROBE_FAILED = "probe_failed"
    ENGINE_STARTING = "engine_starting"
    ENGINE_STARTED = "engine_started"
    ENGINE_FAILED = "engine_failed"


_RETRYABLE = {LaunchState.NOT_READY, LaunchState.PROBE_FAILED, LaunchState.ENGINE_FAILED}


class MiniQmtLaunchHealth(TypedDict):
    state: LaunchState
    retry_remaining: int
    can_retry: bool


def _retry_request(directory: Path, remaining: int) -> Path:
    return directory / f"retry-{remaining}"


def read_launch_health(directory: Path) -> MiniQmtLaunchHealth:
    try:
        payload = json.loads((directory / "status.json").read_text(encoding="utf-8"))
        state = LaunchState(payload["state"])
        remaining = payload["retry_remaining"]
        if type(remaining) is not int or not 0 <= remaining <= MAX_MANUAL_RETRIES:
            raise ValueError("MiniQMT 重试额度无效")
        can_retry = state in _RETRYABLE and remaining > 0
        if can_retry and _retry_request(directory, remaining).is_file():
            return {
                "state": LaunchState.PROBING,
                "retry_remaining": remaining - 1,
                "can_retry": False,
            }
        return {"state": state, "retry_remaining": remaining, "can_retry": can_retry}
    except (OSError, ValueError, TypeError, KeyError):
        logger.debug("MiniQMT 启动状态读取失败", exc_info=True)
        return {"state": LaunchState.STATUS_UNAVAILABLE, "retry_remaining": 0, "can_retry": False}


def request_launch_retry(directory: Path, remaining: int) -> bool:
    health = read_launch_health(directory)
    if not health["can_retry"] or health["retry_remaining"] != remaining:
        return False
    try:
        # 同一额度只接受一次，文件保留到 launcher 退出，迟到的并发请求也无法重投。
        with _retry_request(directory, remaining).open("x", encoding="utf-8"):
            pass
    except (FileExistsError, FileNotFoundError):
        logger.debug("MiniQMT 重试请求已提交或 launcher 已退出")
    else:
        return True
    return False


class MiniQmtLaunch:
    """只由 launcher 主线程调用。所有尝试经同一个引擎启动回调。"""

    def __init__(self, *, share_with_web: bool, skip_detect: bool) -> None:
        self._state = LaunchState.PROBING
        self._proc: subprocess.Popen | None = None
        self._directory: TemporaryDirectory[str] | None = None
        if share_with_web:
            try:
                self._directory = TemporaryDirectory(
                    prefix="mt-miniqmt-", ignore_cleanup_errors=True
                )
            except OSError:
                logger.exception("MiniQMT 启动状态目录创建失败")
        self._remaining = MAX_MANUAL_RETRIES if self._directory and not skip_detect else 0
        self._dirty = False
        self._publish(LaunchState.PROBING)

    @property
    def directory(self) -> str:
        return self._directory.name if self._directory else ""

    @property
    def process(self) -> subprocess.Popen | None:
        """当前受监督的引擎子进程句柄（``None`` = 从未启动或已观测到退出）。

        2026-12-03 xtquant 数据自愈接线：launcher 自愈监督器经本属性判活/观测
        退出码，重启统一走 :meth:`start` 以保持 Web ``/api/health`` 的
        ``miniqmt_launch`` 状态与真实子进程一致。
        """
        return self._proc

    def close(self) -> None:
        if self._directory:
            self._directory.cleanup()

    def _publish(self, state: LaunchState) -> None:
        self._state = state
        logger.info("MiniQMT 启动状态 %s，剩余手动重试 %d 次", state, self._remaining)
        self._dirty = True
        self._flush_status()

    def _flush_status(self) -> None:
        if self._directory and self._dirty:
            try:
                atomic_write_json(
                    Path(self.directory) / "status.json",
                    {"state": self._state, "retry_remaining": self._remaining},
                )
                self._dirty = False
            except OSError:
                logger.exception("MiniQMT 启动状态写入失败")

    def probe(
        self, resolve: Callable[[int], dict[str, str]], *, attempts: int = DEFAULT_AUTO_ATTEMPTS
    ) -> dict[str, str]:
        try:
            env = resolve(attempts)
        except MiniQmtProbeError:
            env = {}
            state = LaunchState.PROBE_FAILED
        else:
            state = LaunchState.ENGINE_STARTING if env else LaunchState.NOT_READY
        self._publish(state)
        return env

    def start(
        self, env: dict[str, str], spawn: Callable[[dict[str, str]], subprocess.Popen]
    ) -> None:
        try:
            self._proc = spawn(env)
        except MiniQmtTraderNotReady as exc:
            logger.info("MiniQMT 交易通道未就绪，不启动引擎：%s", exc)
            self._publish(LaunchState.NOT_READY)
            return
        except OSError:
            logger.exception("HFT Engine 创建进程失败")
            self._publish(LaunchState.ENGINE_FAILED)
            return
        # 2026-12-03 数据自愈：重启路径（自愈监督器经本方法拉起）必须把状态从
        # ENGINE_FAILED 推回 ENGINE_STARTING，否则 Web /api/health 的
        # miniqmt_launch 会在引擎重启成功后仍显示失败；初次启动经 probe() 已置
        # 同一状态，重复发布幂等（同值写盘 + 日志）。
        self._publish(LaunchState.ENGINE_STARTING)

    def terminate(self, timeout: float = 10.0) -> bool:
        """终止当前受监督引擎子进程（自愈重启前的旧实例，2026-12-03 审计 F-1）。

        返回 ``True`` 仅当「进程确实已退出且句柄已清空」；终止/强杀失败一律返回
        ``False`` 并保留 ``_proc``（调用方据此判定重启不可行，不再假成功）。
        2026-12-03 复审计 F-1c：旧实现异常路径仍 return True 且清句柄，会让旧引擎
        继续占用单实例 PID 锁并制造假回执。
        """
        proc = self._proc
        if proc is None or proc.poll() is not None:
            self._proc = None
            return False
        try:
            proc.terminate()
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        except (OSError, subprocess.SubprocessError):
            logger.exception("HFT Engine 终止/强杀异常")
        if proc.poll() is None:
            logger.warning("HFT Engine 终止后仍存活，保留句柄并报告终止失败")
            return False
        self._proc = None
        return True

    def observe_exit(self) -> int | None:
        self._flush_status()
        if self._proc is None:
            return None
        code = self._proc.poll()
        if code is not None:
            proc = self._proc
            self._proc = None
            # 2026-12-03 现场 P1：引擎异常退出只在 health 留 engine_failed 太黑盒。
            # 非 0 退出把子进程输出尾部落到 STATE 根，/api/health 只读回显。
            if code != 0:
                record_engine_failure(proc, code)
            self._publish(LaunchState.ENGINE_FAILED)
        elif self._state is LaunchState.ENGINE_STARTING:
            self._publish(LaunchState.ENGINE_STARTED)
        return code

    def retry_if_requested(
        self,
        resolve: Callable[[int], dict[str, str]],
        spawn: Callable[[dict[str, str]], subprocess.Popen],
    ) -> None:
        if (
            self._proc is None
            and self._state in _RETRYABLE
            and self._remaining > 0
            and _retry_request(Path(self.directory), self._remaining).is_file()
        ):
            self._remaining -= 1
            self._publish(LaunchState.PROBING)
            env = self.probe(resolve, attempts=1)
            if env:
                self.start(env, spawn)
