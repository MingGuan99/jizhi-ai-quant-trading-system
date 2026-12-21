"""发行终端 Web 子进程监督状态机 (自 run_xtquant_launcher 抽出)。

抽取背景 (2026-09-30, 独立审计 #6710 合并清偿): master #6705 的
「Web 事件环存活自检 + 子进程有界重启监督」(408 行) 与本 PR 的
``python_large_files`` 清偿 (launcher ≤1000 行) 在合并后相撞 —— 合并树
launcher 回到 1365 行。本模块把**纯监督逻辑**(常量 + WebSupervisor 状态机 +
退出码归因 + 限额解析 + 快照核心)**逐字搬迁**至此, 语义/判据/顺序/日志文案
零改动; launcher 侧保留同名再导出 (既有 ``launcher.<name>`` 访问入口不变)。

留 launcher 不搬的部分 (依赖 launcher 模块级进程编排全局, 见各处注释):
``_web_supervisor`` 全局 / ``mark_shutting_down`` / ``install_web_supervisor`` /
``should_exit_main_loop`` / ``build_web_supervisor`` / ``_spawn_web`` /
``_start_web_monitor`` / ``web_supervision_snapshot`` 薄壳。

logger 名沿用 "hx.launcher" —— 与父模块同一 Logger 对象 (getLogger 单例),
``patch.object(launcher.logger, ...)`` 与 ``caplog`` 对新模块日志的捕获口径
不变。
"""

from __future__ import annotations

import logging
import subprocess
import time
from typing import Any, Callable

from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger("hx.launcher")


#: Web 重启限额（次/小时）的 env 开关名（``0`` = 关闭自动重启）。
WEB_RESTART_MAX_PER_HOUR_ENV = "MT_LAUNCHER_WEB_RESTART_MAX_PER_HOUR"

#: Web 重启限额默认值（次/小时）。
WEB_RESTART_MAX_PER_HOUR_DEFAULT = 5

#: 首次重启退避（秒），随后逐次翻倍。
WEB_RESTART_BACKOFF_INITIAL_SEC = 10.0

#: 重启退避封顶（秒）。
WEB_RESTART_BACKOFF_MAX_SEC = 60.0

#: 重启限额的滚动窗口（秒）。
WEB_RESTART_WINDOW_SEC = 3600.0

#: Web 事件环存活自检的「自我了结」退出码（web_monitor/loop_guard.py）。
WEB_LOOP_GUARD_EXIT_CODE = 3


class WebSupervisor:
    """Web 子进程监督状态机：检出退出 → 有界退避 → 重启（关停期/超限绝不重启）。

    - **退避**：首次 :data:`WEB_RESTART_BACKOFF_INITIAL_SEC`（10s），随后逐次翻倍、
      封顶 :data:`WEB_RESTART_BACKOFF_MAX_SEC`（60s）；
    - **限额**：滚动 :data:`WEB_RESTART_WINDOW_SEC`（1h）窗口内最多 ``max_per_hour``
      次（默认 :data:`WEB_RESTART_MAX_PER_HOUR_DEFAULT`=5，env 可配）。用尽 ⇒ ERROR
      留痕 + ``exhausted`` **永久置位**：不再重启该子进程，但 launcher 与引擎照常
      活着（有界而非无限重试；要恢复须人工处置并重启终端）。
    - **等待形态**：不 ``sleep``、不阻塞 —— 只记 ``_pending_at`` 截止时刻，由主循环
      1s 节拍推进，``tick()`` 到点才真重启。这样退避窗口里 launcher 仍在报告子进程
      退出/判活，不会「睡死」60s。
    - ``spawn`` 闭包由调用方提供，且**初次启动与重启共用同一个** ⇒ ``secure_env``
      单源（每次重启都是同一份 IPC 密钥/launch token，两端 HMAC 才不会分歧）。
    """

    def __init__(
        self,
        spawn: Callable[[], subprocess.Popen],
        *,
        now: Callable[[], float] = time.monotonic,
        max_per_hour: int | None = None,
        name: str = "web",
    ) -> None:
        self._spawn = spawn
        self._now = now
        self._name = name
        self._max_per_hour = (
            resolve_web_restart_max_per_hour() if max_per_hour is None else int(max_per_hour)
        )
        self._proc: subprocess.Popen | None = None
        self._pending_at: float | None = None
        self._next_backoff: float = WEB_RESTART_BACKOFF_INITIAL_SEC
        #: 限额窗口内的**尝试时刻**（含 spawn 失败的重试 —— 限额管的是「试了几次」，
        #: 否则 spawn 持续失败时会变成无限重试，与「有界」相悖）。
        self._attempt_times: list[float] = []
        self._restarts_total = 0
        self._last_restart_at: float | None = None
        self._last_returncode: int | None = None
        self._backoff_history: list[float] = []
        self._exhausted = False
        self._shutting_down = False

    # ── 对外接线 ──────────────────────────────────────────────────────────

    def start(self) -> subprocess.Popen:
        """初次启动（与重启共用同一 ``spawn`` 闭包 ⇒ 同一份 secure_env）。"""
        proc = self._spawn()
        self.bind(proc)
        return proc

    def bind(self, proc: subprocess.Popen) -> None:
        """登记当前被监督的 Web 进程句柄。"""
        self._proc = proc

    def note_shutdown(self) -> None:
        """进入关停态：既不重启，也不保留待重启（否则主循环退不出去）。"""
        self._shutting_down = True
        self._pending_at = None

    def restart_pending(self) -> bool:
        """是否有已排定、尚未到点执行的 Web 重启。"""
        return self._pending_at is not None and not self._shutting_down

    def snapshot(self) -> dict[str, Any]:
        """只读快照（重启次数 / 上次重启时刻 / 最近退出码 / 限额与退避状态）。"""
        pending = self.restart_pending()
        pending_at = self._pending_at
        pending_in: float | None = None
        if pending and pending_at is not None:
            pending_in = max(0.0, pending_at - self._now())
        return {
            "enabled": True,
            "name": self._name,
            "shutting_down": self._shutting_down,
            "restart_count": self._restarts_total,
            "restarts_last_hour": self._window_count(),
            "max_per_hour": self._max_per_hour,
            "last_returncode": self._last_returncode,
            "last_restart_age_sec": (
                None
                if self._last_restart_at is None
                else max(0.0, self._now() - self._last_restart_at)
            ),
            "next_backoff_sec": self._next_backoff,
            "backoff_history": list(self._backoff_history),
            "restart_pending": pending,
            "pending_in_sec": pending_in,
            "exhausted": self._exhausted,
            "pid": None if self._proc is None else self._proc.pid,
        }

    # ── 监督拍 ────────────────────────────────────────────────────────────

    def tick(self) -> bool:
        """监督一拍；返回 ``True`` 表示本拍**实际执行了**一次重启。

        主循环每拍调一次（与 ``_report_child_exits`` 同拍，不另起线程）：
        先检出退出并排定退避，到点才真重启 —— 全部逻辑幂等，可被假时钟反复驱动。
        """
        if self._shutting_down or self._exhausted:
            return False
        pending_at = self._pending_at
        if pending_at is not None:
            if self._now() < pending_at:
                return False
            return self._restart()
        proc = self._proc
        if proc is None or proc.poll() is None:
            return False
        self._on_exit(proc)
        return False

    # ── 内部：退出检出 / 限额 / 重启 ──────────────────────────────────────

    def _on_exit(self, proc: subprocess.Popen) -> None:
        """Web 退出：结构化留痕 → 限额判定 → 排定退避重启。

        归因只写「疑似」：退出码 3 与 ``start_web.py`` 的依赖预检失败码同值，机器
        无法区分，编死归因会把排障引偏（见 :func:`_web_exit_hint`）。

        行为口径：**任何**退出码（含 ``0``）都按监督语义重启 —— Web 单独「正常退出」
        在发行拓扑里并非用户的停机意图（停整机走 Ctrl+C/信号 ⇒ ``mark_shutting_down``
        关停期，绝不重启）；只有限额用尽才停手，并留 ERROR 交人工。
        """
        returncode = proc.poll()
        self._last_returncode = returncode
        logger.warning(
            "[%s] 子进程已退出：PID=%s returncode=%s%s（非关停期，进入监督判定）",
            self._name,
            proc.pid,
            returncode,
            _web_exit_hint(returncode),
        )
        attempts = self._window_count()
        if attempts >= self._max_per_hour:
            self._exhausted = True
            logger.error(
                "[%s] 最近 %.0f 分钟内已尝试重启 %d 次（限额 %d 次/小时，"
                "环境变量 %s 可配）⇒ **停止继续重启该子进程**；引擎与 launcher 保持存活，"
                "交易连接不受影响。恢复方式：确认 Web 故障已排除后重启终端。",
                self._name,
                WEB_RESTART_WINDOW_SEC / 60.0,
                attempts,
                self._max_per_hour,
                WEB_RESTART_MAX_PER_HOUR_ENV,
            )
            return
        self._pending_at = self._now() + self._next_backoff
        logger.warning(
            "[%s] 将在 %.0fs 后进行第 %d 次重启（本小时已尝试 %d/%d 次）",
            self._name,
            self._next_backoff,
            self._restarts_total + 1,
            attempts,
            self._max_per_hour,
        )

    def _window_count(self) -> int:
        """滚动 1 小时窗口内已发生的重启**尝试**次数。"""
        cutoff = self._now() - WEB_RESTART_WINDOW_SEC
        return sum(1 for stamp in self._attempt_times if stamp > cutoff)

    def _restart(self) -> bool:
        """执行一次重启（退避已到点）；``spawn`` 失败则保留退避下拍再试。

        单出口化 (fail_open_returns 棘轮, 2026-09-30 抽取时随迁): ``except`` 只记
        日志, 退避重排与 ``return False`` 统一在失败出口 —— 语义零改变。
        """
        wait = self._next_backoff
        self._pending_at = None
        self._attempt_times.append(self._now())
        spawned: subprocess.Popen | None = None
        try:
            spawned = self._spawn()
        except OSError as exc:
            logger.error("[%s] 重启失败（OSError）：%s；%.0fs 后重试", self._name, exc, wait)
        if spawned is None:
            # spawn 失败同样计入小时窗口限额（2026-09-30 24h 审计）：限额闸此前只在
            # 「起了又退」的 _on_exit 生效 —— Web 成功启动一次后退出、随后 spawn
            # 持续失败（解释器缺失/预检失败）时，本分支只重排退避 ⇒ 每 60s（退避
            # 封顶）无限重试，与「有界重启监督」相悖。
            if self._window_count() >= self._max_per_hour:
                self._exhausted = True
                logger.error(
                    "[%s] 最近 %.0f 分钟内已尝试重启 %d 次（限额 %d 次/小时，环境变量 %s "
                    "可配）且 spawn 持续失败 ⇒ **停止继续重启该子进程**；引擎与 launcher "
                    "保持存活，交易连接不受影响。恢复方式：确认 Web 故障已排除后重启终端。",
                    self._name,
                    WEB_RESTART_WINDOW_SEC / 60.0,
                    self._window_count(),
                    self._max_per_hour,
                    WEB_RESTART_MAX_PER_HOUR_ENV,
                )
                return False
            self._pending_at = self._now() + wait
            return False
        proc = spawned
        self.bind(proc)
        self._restarts_total += 1
        self._last_restart_at = self._now()
        self._backoff_history.append(wait)
        self._next_backoff = min(wait * 2.0, WEB_RESTART_BACKOFF_MAX_SEC)
        logger.info(
            "[%s] 已重启：PID=%s 累计第 %d 次（本次退避 %.0fs，下次 %.0fs，"
            "本小时 %d/%d 次，最近退出码 %s）",
            self._name,
            proc.pid,
            self._restarts_total,
            wait,
            self._next_backoff,
            self._window_count(),
            self._max_per_hour,
            self._last_returncode,
        )
        return True


def _web_exit_hint(returncode: int | None) -> str:
    """Web 退出码的可读归因（空串 = 无特别归因，不编造）。

    ``returncode == WEB_LOOP_GUARD_EXIT_CODE``（3）时明确标注「疑似事件环存活自检
    自我了结」—— 这是 2026-09-29 事故的形态之一（Web 自判事件环卡死而自我了结）。
    该码与 ``start_web.py::_DEP_EXIT_CODE = 3``（依赖预检失败）**同值**，故只能写
    「疑似」并并列另一可能，不把归因说死（错指引比不提示更坏）。
    """
    if returncode == WEB_LOOP_GUARD_EXIT_CODE:
        return (
            "（疑似事件环存活自检自我了结，见 web_monitor/loop_guard.py；"
            "该码亦为 start_web.py 依赖预检失败码，需人看日志区分）"
        )
    return ""


def resolve_web_restart_max_per_hour() -> int:
    """Web 重启限额（次/小时）：env 覆盖 → 默认；非法值回落默认并留痕。

    ``0`` 是**合法**取值 = 关闭自动重启（只留痕，不拉起新进程）；负值/非整数一律
    fail-safe 回落默认（配置写错不得变成「无限重启」）。

    单出口化 (fail_open_returns 棘轮, 2026-09-30 抽取时随迁): ``except`` 只记
    日志 + 哨兵置空, 出口统一在下 —— 语义零改变 (非整数仍回落默认)。
    """
    raw = env_str_raw(WEB_RESTART_MAX_PER_HOUR_ENV).strip()
    if not raw:
        return WEB_RESTART_MAX_PER_HOUR_DEFAULT
    value: int | None = None
    try:
        value = int(raw)
    except ValueError:
        logger.warning(
            "%s=%r 不是整数，回落默认限额 %d 次/小时",
            WEB_RESTART_MAX_PER_HOUR_ENV,
            raw,
            WEB_RESTART_MAX_PER_HOUR_DEFAULT,
        )
    if value is None:
        return WEB_RESTART_MAX_PER_HOUR_DEFAULT
    if value < 0:
        logger.warning(
            "%s=%d 为负值，回落默认限额 %d 次/小时（0 = 关闭自动重启）",
            WEB_RESTART_MAX_PER_HOUR_ENV,
            value,
            WEB_RESTART_MAX_PER_HOUR_DEFAULT,
        )
        return WEB_RESTART_MAX_PER_HOUR_DEFAULT
    return value


def supervise_web_once(supervisor: WebSupervisor | None) -> None:
    """推进一拍 Web 监督（异常绝不外溢到主循环）。

    G8 独立审计（#6705 随访）P3：``WebSupervisor.tick`` 只把 ``OSError`` 视为
    spawn 失败；``_spawn`` 闭包里任何**非 OSError** 异常（参数装配缺陷等）会沿
    ``tick()`` → launcher 主循环炸进 ``finally`` → ``_kill_all()`` **连带杀引擎**
    —— Web 侧一个装配 bug 不该有掀翻整个交易栈的爆炸半径。监督拍失败只损失
    「本轮重启推进」，下一拍自然重试；留 ERROR 供人工排查。

    实现落在本模块（而非 launcher）以守住 launcher ≤1000 行的抽取纪律
    （2026-09-30 #6710）；launcher 侧同名再导出，``launcher.<name>`` 入口不变。
    """
    if supervisor is None:
        return
    try:
        supervisor.tick()
    except Exception:
        logger.exception("Web 监督拍异常（本轮跳过，主循环继续）")


def _web_supervision_snapshot(
    supervisor: WebSupervisor | None, shutting_down: bool
) -> dict[str, Any]:
    """Web 监督面快照核心（参数化版；launcher 侧 ``web_supervision_snapshot``
    是绑定模块级全局的薄壳）。

    无监督器（``--no-web`` 或尚未启动 Web）时返回 ``enabled=False`` 的同形状字典 ——
    消费方永远拿到同构结构，不必分支。
    """
    if supervisor is None:
        return {
            "enabled": False,
            "name": "web",
            "shutting_down": shutting_down,
            "restart_count": 0,
            "restarts_last_hour": 0,
            "max_per_hour": resolve_web_restart_max_per_hour(),
            "last_returncode": None,
            "last_restart_age_sec": None,
            "next_backoff_sec": WEB_RESTART_BACKOFF_INITIAL_SEC,
            "backoff_history": [],
            "restart_pending": False,
            "pending_in_sec": None,
            "exhausted": False,
            "pid": None,
        }
    snapshot = supervisor.snapshot()
    # 关停标志取「模块级 OR 监督器级」：两条置位路径（主循环 finally 与信号）任一
    # 命中都必须体现在对外快照里。
    snapshot["shutting_down"] = bool(shutting_down) or bool(snapshot["shutting_down"])
    return snapshot
