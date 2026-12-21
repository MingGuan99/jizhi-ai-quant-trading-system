"""HFT 引擎异常退出的原因留痕（启动器写入、Web ``/api/health`` 只读）。

事故背景（2026-12-03，1.0.84 现场 P1）：引擎因配置校验拒启后子进程直接退出，
启动器只把 ``miniqmt_launch.state`` 置成 ``engine_failed``，桌面端只显示
「引擎未启动」，看不到任何原因；排障只能手工按启动器 env 复跑引擎抓日志。

本模块负责三件事（其余接线保持最小）：

1. 在启动器侧**有界**捕获引擎子进程 stdout/stderr 尾部（默认 40 行、
   单行 500 字符），不把整份日志读进内存；
2. 引擎非 0 退出时把 ``time / returncode / reason / stderr_tail /
   env_profile`` 原子写到 ``<STATE>/logs/engine_start_failure.json``；写入前把
   上一份最新滚入 ``engine_start_failure.<n>.json`` 历史（``reset`` 亦同），
   只留最近 :data:`MAX_FAILURE_HISTORY` 份、超出删最旧 —— 根治「每次启动
   reset 冲掉上一轮 reason/stderr_tail」的取证缺口；
3. 提供只读 :func:`read_engine_start_failure` 供 ``/api/health`` 使用（仍只读最新，
   历史经 :func:`failure_history_paths` 供排障读取）。

安全边界：写入前统一脱敏 —— 敏感 env 的**值**、``password=`` / ``token=``
等赋值形态、``redis://user:pass@`` 连接串一律替换为 ``***``；``env_profile``
只保留非敏感白名单键。任何落盘失败只 warning，不影响引擎启动/退出语义。
"""

from __future__ import annotations

import json
import logging
import re
import subprocess
import sys
import threading
import weakref
from collections import deque
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json, replace_with_transient_retry
from my_trader_pkg.common.runtime_paths import runtime_data_dirs
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

#: 落盘 schema；字段只增不改，Web/前端按此断言。
ENGINE_START_FAILURE_SCHEMA = "engine_start_failure.v1"
#: STATE 根 logs 目录下的固定文件名（唯一写点 = 启动器）。
ENGINE_START_FAILURE_FILENAME = "engine_start_failure.json"
#: 失败记录历史滚动保留份数（2026-12-10）。最新失败写盘前把上一份滚入
#: ``engine_start_failure.<n>.json``（n=1 最新、编号越大越旧），只留最近 N 份、
#: 超出删最旧。``reset_engine_start_failure`` 复用同一滚动逻辑，不再丢弃上一轮原因。
#: 本处是固定名编号环（单文件、按份数、无自然日语义），与
#: ``atomic_io.rotate_daily_backups`` 的自然日备份轮转语义不同、不复用。
MAX_FAILURE_HISTORY = 10
#: 尾部行数上限与单行字符上限（防止超长堆栈/单行刷屏撑爆 JSON 与 UI）。
MAX_TAIL_LINES = 40
MAX_LINE_CHARS = 500
#: 每个捕获器（stdout 与 stderr **合计**）**转发**到启动器 stdout/stderr 的字符上限
#: （按 `_normalize_line` 归一后的 str 长度计；内存占用约为其 1–4 倍）。
#: 两路输出共享同一 `ProcessOutputTail`，额度与 `_forward` 都是**实例级**：任一路
#: 触顶即两路同停转发（合计上限比「每路各自 N」更安全，见 `_reserve_forward`）。
#: 读取线程必须继续排空管道（否则 PIPE 写满会把引擎写日志阻塞在 WriteFile 上，
#: 见 `_drain` 契约），但转发必须有界：跑飞的引擎或异常输出流若逐行无限输出，
#: 会把启动器 stdout 与上游捕获缓冲撑到 MemoryError。
#: 事故（2026-12-07 L3 pytest-5i）：该上限缺位时，一个无限输出的捕获线程喂出了
#: 数 GB 捕获缓冲，pytest 的 junitxml `write_captured_output` 在
#: `report.capstdout` 上抛 MemoryError，进程 5400s 不退出 ⇒ 整批 no data。
MAX_FORWARD_CHARS = 8 * 1024 * 1024
#: 敏感 env 名：其**值**不得出现在日志/health/UI；只用于脱敏，不参与业务。
SENSITIVE_ENV_NAMES: tuple[str, ...] = (
    "BIGQMT_REDIS_PASSWORD",
    "MT_ADMIN_PASSWORD",
    "MT_WEB_JWT_SECRET",
    "MT_IPC_SECRET",
    "MT_IPC_LAUNCH_TOKEN",
    "MT_LICENSE_KEY",
    "XTQUANT_TOKEN",
    "CTP_PASSWORD",
    "CTP_AUTH_CODE",
    "HX_PASSWORD",
    "HX_PWD",
)
#: env_profile 允许落盘的键（配置文件路径/通道/开关，不含任何凭证值）。
_PROFILE_ENV_KEYS: tuple[str, ...] = (
    "MT_ENV",
    "MT_CHANNEL",
    "XTQUANT_BACKEND",
    "XTQUANT_DATA_PROFILE",
    "XTQUANT_EXECUTION_PROFILE",
    "XTQUANT_ONLY",
    "XTQUANT_DATA_ENABLED",
    "XTQUANT_TRADER_ENABLED",
    "XTQUANT_EXEC_ENABLED",
    "BIGQMT_CONFIG",
    "BIGQMT_ACCOUNT_ID",
    "MT_ACCOUNTS",
)
#: 语义提示词：优先取这些行作为一句话原因（现场主要形态见事故背景）。
_REASON_HINTS: tuple[str, ...] = (
    "CRITICAL",
    "FATAL",
    "Traceback",
    "SystemExit",
    "失败",
    "错误",
    "异常",
    "拒绝",
)
_ASSIGNMENT_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|token|secret|authorization|api[_-]?key)\b(\s*[:=]\s*)(\S+)"
)
_URL_CREDENTIAL_RE = re.compile(r"(?i)\b(redis|rediss|amqp|http|https)://[^@\s/]+@")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
#: Python 异常行（可带日志前缀/模块路径）。根因通常先于清理期 Traceback 出现，
#: 因而单独按时间正序识别，不能只靠末尾的语义提示词倒序猜测。
_EXCEPTION_LINE_RE = re.compile(
    r"\b(?:[A-Za-z_]\w*\.)*[A-Za-z_]\w*(?:Error|Exception|Exit|Interrupt|Incomplete)(?::|\s*$)"
)


def redact_secrets(text: str) -> str:
    """把明文凭证从一行文本里替换成 ``***``（幂等、纯函数）。"""
    value = str(text or "")
    for name in SENSITIVE_ENV_NAMES:
        secret = env_str_raw(name, "")
        if len(secret) >= 4:
            value = value.replace(secret, "***")
    value = _ASSIGNMENT_RE.sub(r"\1\2***", value)
    value = _URL_CREDENTIAL_RE.sub(r"\1://***@", value)
    value = _CONTROL_RE.sub("", value)
    return value


def _normalize_line(raw: bytes | str) -> str:
    """解码 + 去换行 + 脱敏 + 单行截断；空行原样返回空串。"""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
    text = redact_secrets(text.rstrip("\r\n")).rstrip()
    return text[:MAX_LINE_CHARS]


def summarize_env(env: Mapping[str, str] | None) -> dict[str, str]:
    """只保留非敏感白名单键（值再脱敏），供失败记录/health 摘要使用。"""
    if not env:
        return {}
    summary: dict[str, str] = {}
    for key in _PROFILE_ENV_KEYS:
        value = str(env.get(key, "") or "").strip()
        if value:
            summary[key] = redact_secrets(value)[:MAX_LINE_CHARS]
    return summary


def failure_path() -> Path:
    """失败记录落点：``<STATE>/logs/engine_start_failure.json``。"""
    return runtime_data_dirs()["logs"] / ENGINE_START_FAILURE_FILENAME


def _history_path(path: Path, index: int) -> Path:
    """历史文件路径：``engine_start_failure.<index>.json``。"""
    return path.with_name(f"{path.stem}.{index}{path.suffix}")


def failure_history_paths() -> list[Path]:
    """现存历史失败文件路径（按编号 1..N 升序，1=最新历史）。

    只列历史文件，不含最新 :func:`failure_path`；供排障读取最近 N 轮失败原因。
    """
    path = failure_path()
    out: list[Path] = []
    for index in range(1, MAX_FAILURE_HISTORY + 1):
        candidate = _history_path(path, index)
        if candidate.exists():
            out.append(candidate)
    return out


def _rotate_latest_into_history() -> None:
    """把最新失败记录滚入历史（.1 最新、编号越大越旧），超出 N 份删最旧。

    仅当最新文件存在时才滚动，否则不扰动既有历史（幂等）。后移写盘走
    :func:`~my_trader_pkg.common.atomic_io.replace_with_transient_retry` 的 Windows
    瞬时占用重试（杀软/索引服务短锁自愈），与 ``atomic_write_json`` 落盘口径一致；
    任何一步 OSError 仍只 warning、不抛出 —— 历史留证是尽力而为、不得阻断启动/退出
    语义。I/O 失败时可能丢一份历史或留下编号空洞（尽力而为的退化形态），
    :func:`failure_history_paths` 允许编号不连续、升序仍为由新到旧。
    """
    path = failure_path()
    if not path.exists():
        return
    for index in range(MAX_FAILURE_HISTORY - 1, 0, -1):
        src = _history_path(path, index)
        dst = _history_path(path, index + 1)
        if src.exists():
            try:
                replace_with_transient_retry(src, dst)
            except OSError as exc:
                logger.warning("引擎失败历史后移失败（不阻断）: %s -> %s (%s)", src, dst, exc)
    try:
        replace_with_transient_retry(path, _history_path(path, 1))
    except OSError as exc:
        logger.warning("引擎失败记录滚入历史失败（不阻断）: %s (%s)", path, exc)


def _derive_reason(lines: Sequence[str]) -> str:
    """优先最早的真实异常；无异常行时再按语义提示取尾部摘要。"""
    for line in lines:
        if _EXCEPTION_LINE_RE.search(line):
            return line[:MAX_LINE_CHARS]
    for line in reversed(lines):
        if any(hint in line for hint in _REASON_HINTS):
            return line[:MAX_LINE_CHARS]
    for line in reversed(lines):
        if line.strip():
            return line[:MAX_LINE_CHARS]
    return "引擎异常退出（无 stderr/stdout 输出）"


class ProcessOutputTail:
    """引擎子进程 stdout/stderr 的有界尾部捕获器。

    设计要点（ORCH-1 事故的防复发）：读取线程**永不因转发失败而停止** ——
    转发（写启动器自身 stdout/stderr）异常只关闭转发，读取继续排空管道，
    避免旧实现「reader 猝死 → PIPE 写满 → 引擎写日志永久阻塞」。
    """

    def __init__(self, *, max_lines: int = MAX_TAIL_LINES, forward: bool = True) -> None:
        self._lines: deque[str] = deque(maxlen=max_lines)
        self._lock = threading.Lock()
        self._forward = forward
        #: 已转发字符数（stdout 与 stderr **合计**，与 `_forward` 同受 `_lock` 保护）。
        self._forwarded = 0
        self.env_profile: dict[str, str] = {}
        self._threads: list[threading.Thread] = []

    def add_line(self, raw: bytes | str) -> None:
        line = _normalize_line(raw)
        with self._lock:
            self._lines.append(line)

    def tail(self) -> list[str]:
        with self._lock:
            return list(self._lines)

    def reason(self) -> str:
        return _derive_reason(self.tail())

    def _forward_line(self, line: str, sink: Any) -> None:
        if not self._forward or sink is None:
            return
        try:
            sink.write(line + "\n")
            sink.flush()
        except Exception:  # 转发失败只降级为不再转发，读取必须继续
            self._forward = False

    def _reserve_forward(self, chars: int) -> bool | None:
        """为一行转发预留字符额度；额度是**每个捕获器合计**（stdout + stderr）。

        返回 True = 允许转发；False = 本次触顶（已把共享的 `_forward` 关掉，调用方
        只打一次告警）；None = 转发已关闭，调用方静默跳过。
        """
        with self._lock:
            if not self._forward:
                return None
            if self._forwarded + chars > MAX_FORWARD_CHARS:
                self._forward = False
                return False
            self._forwarded += chars
            return True

    def _drain(self, stream: Any, sink: Any) -> None:
        """排空一路子进程输出：留尾部（有界）+ 有界转发，读到 EOF 才退出。

        EOF 判据用「falsy」，不是 `iter(stream.readline, b"")` —— 后者只在 bytes
        流上成立：text 流 EOF 返回 `""`、永远匹配不到 `b""` ⇒ 死循环转发空行。同理，
        任何「readline 永不出 EOF」的替身（测试里 Mock 属性返回 Mock，既非 bytes 也
        非 str）会让本线程无限打印 `<Mock ...>`：既烧 CPU，又把 pytest 捕获缓冲撑到
        junitxml MemoryError（2026-12-07 L3 5i 事故）。故非字节/文本返回值一律留痕
        后停止读取；转发量另受 :data:`MAX_FORWARD_CHARS` 约束（stdout 与 stderr
        **合计**，任一路触顶后两路同停；排空不停，只停转发）。``sink is None``
        （pythonw 无控制台）时既不累计额度、也不打上限告警。
        """
        try:
            while True:
                raw = stream.readline()
                if not raw:  # b"" / "" ⇒ EOF
                    break
                if not isinstance(raw, (bytes, bytearray, str)):
                    logger.warning(
                        "引擎输出流返回非字节/文本类型 %s，停止捕获（防无限转发）",
                        type(raw).__name__,
                    )
                    break
                if isinstance(raw, bytearray):
                    raw = bytes(raw)
                self.add_line(raw)
                if sink is None or not self._forward:
                    # 无控制台（pythonw）/ 转发已关：不累计额度，也不打上限告警。
                    continue
                line = _normalize_line(raw)
                verdict = self._reserve_forward(len(line) + 1)
                if verdict is None:
                    continue
                if verdict is False:
                    logger.warning(
                        "[engine] 输出转发超过 %d 字符上限（stdout+stderr 合计），"
                        "后续仅留尾部（管道继续排空）",
                        MAX_FORWARD_CHARS,
                    )
                    continue
                self._forward_line(line, sink)
        except Exception:
            logger.debug("引擎输出捕获线程结束（读取异常）", exc_info=True)
        finally:
            try:
                stream.close()
            except Exception:
                logger.debug("引擎输出流关闭失败", exc_info=True)

    def start(self, proc: subprocess.Popen[Any]) -> None:
        for stream, sink in (
            (getattr(proc, "stdout", None), getattr(sys, "stdout", None)),
            (getattr(proc, "stderr", None), getattr(sys, "stderr", None)),
        ):
            if stream is None:
                continue
            thread = threading.Thread(
                target=self._drain,
                args=(stream, sink),
                name="engine-output-tail",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)


#: 进程 → 捕获器注册表（弱引用，进程对象回收即自动摘除，避免全局泄漏）。
_CAPTURES: weakref.WeakKeyDictionary[Any, ProcessOutputTail] = weakref.WeakKeyDictionary()
_CAPTURES_LOCK = threading.Lock()


def register_capture(proc: subprocess.Popen[Any], capture: ProcessOutputTail) -> None:
    """把捕获器绑定到进程（``attach_output_capture`` 与测试共用这一入口）。"""
    with _CAPTURES_LOCK:
        _CAPTURES[proc] = capture


def _lookup_capture(proc: subprocess.Popen[Any] | None) -> ProcessOutputTail | None:
    if proc is None:
        return None
    with _CAPTURES_LOCK:
        return _CAPTURES.get(proc)


def attach_output_capture(
    proc: subprocess.Popen[Any],
    *,
    env_profile: Mapping[str, str] | None = None,
) -> ProcessOutputTail | None:
    """为已用 ``capture_output=True`` 启动的引擎进程挂上尾部捕获器。"""
    stdout = getattr(proc, "stdout", None)
    stderr = getattr(proc, "stderr", None)
    if stdout is None and stderr is None:
        return None
    capture = ProcessOutputTail()
    capture.env_profile = summarize_env(env_profile)
    register_capture(proc, capture)
    capture.start(proc)
    return capture


def record_engine_failure(proc: subprocess.Popen[Any] | None, returncode: int) -> Path | None:
    """引擎异常退出时落盘失败记录；任何异常都不得掀翻启动器主循环。"""
    capture = _lookup_capture(proc)
    tail = capture.tail() if capture is not None else []
    env_profile = capture.env_profile if capture is not None else {}
    return write_engine_start_failure(
        returncode=returncode,
        stderr_tail=tail,
        env_profile=env_profile,
    )


def write_engine_start_failure(
    *,
    returncode: int,
    stderr_tail: Sequence[str],
    env_profile: Mapping[str, str] | None = None,
) -> Path | None:
    """原子写失败记录；失败只 warning 并返回 ``None``（不猜、不抛）。"""
    lines = [_normalize_line(line) for line in list(stderr_tail)[-MAX_TAIL_LINES:]]
    payload = {
        "schema": ENGINE_START_FAILURE_SCHEMA,
        "time": now_cn().isoformat(timespec="seconds"),
        "returncode": int(returncode),
        "reason": _derive_reason(lines),
        "stderr_tail": lines,
        "env_profile": summarize_env(env_profile),
    }
    path = failure_path()
    written: Path | None = path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # 写新纪录前把上一份最新滚入历史（保留最近 N 份、超出删最旧），
        # 使循环重启时上一轮 reason/stderr_tail 仍可回查。
        _rotate_latest_into_history()
        atomic_write_json(path, payload)
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("引擎启动失败记录写入失败（不影响启动）: %s (%s)", path, exc)
        written = None
    else:
        logger.warning("引擎异常退出（rc=%s），失败原因已留痕: %s", int(returncode), path)
    return written


def reset_engine_start_failure() -> None:
    """新的启动尝试开始：把上一轮失败滚入历史（不丢），并清空最新（幂等）。

    滚动后最新文件已被改名移除；若滚动因 OSError 失败，最新仍保留（宁留证据
    不丢），只 warning 不阻断启动语义。
    """
    _rotate_latest_into_history()


def read_engine_start_failure() -> dict[str, Any] | None:
    """只读失败记录；文件缺失/不可解析 ⇒ ``None``（不猜、不伪造原因）。"""
    path = failure_path()
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        payload = None
    if not isinstance(payload, dict):
        return None
    if payload.get("schema") != ENGINE_START_FAILURE_SCHEMA:
        return None
    return payload


__all__ = [
    "ENGINE_START_FAILURE_FILENAME",
    "ENGINE_START_FAILURE_SCHEMA",
    "MAX_FAILURE_HISTORY",
    "MAX_FORWARD_CHARS",
    "MAX_LINE_CHARS",
    "MAX_TAIL_LINES",
    "ProcessOutputTail",
    "attach_output_capture",
    "failure_history_paths",
    "failure_path",
    "read_engine_start_failure",
    "record_engine_failure",
    "redact_secrets",
    "register_capture",
    "reset_engine_start_failure",
    "summarize_env",
    "write_engine_start_failure",
]
