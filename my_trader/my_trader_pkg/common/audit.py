"""统一审计日志基础设施

为 adapters/huaxin/client_lifecycle.py、ipc_dispatcher.py、web_monitor/audit_log.py
提供共享的审计写入能力，消除三套独立实现之间的格式/签名/轮转不一致问题。

功能:
- HMAC-SHA256 签名的防篡改审计行
- 跨平台文件锁 (Windows msvcrt / Linux fcntl)
- 日志轮转 (可配置大小上限与备份数)
- 过期清理 (可配置保留天数)
- 敏感字段脱敏
- 线程安全的异步写入 (run_in_executor)

使用方式::

    from my_trader_pkg.common.audit import AuditWriter

    writer = AuditWriter(
        log_dir="logs",
        log_name="commands.log",
        max_bytes=100 * 1024 * 1024,
        backup_count=30,
        retention_days=200,
    )
    writer.write("SUBMIT_ORDER", True, {"symbol": "600000.SH", "qty": 100})
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import logging
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterator

logger = logging.getLogger(__name__)

_HMAC_KEY_ENV = "MT_AUDIT_HMAC_KEY"

# A-01 修复：无密钥告警标志，确保每个进程只打印一次 warning
_hmac_key_missing_warned: bool = False


def _warn_hmac_key_missing() -> None:
    """MT_AUDIT_HMAC_KEY 未设置时打印 warning（每进程最多一次）。

    旧的 MT_AUDIT_HMAC_REQUIRED 只对传统远端部署强制；Windows MiniQMT
    单机发行版以本地 SHA-256 哈希链为权威完整性证据，HMAC 作为可选增强。
    """
    global _hmac_key_missing_warned
    if _hmac_key_missing_warned:
        return
    from my_trader_pkg.env_utils import env_str

    required = env_str("MT_AUDIT_HMAC_REQUIRED", "").strip().lower() in ("1", "true", "yes")
    profile = env_str("MT_DEPLOYMENT_PROFILE", "").strip().lower()
    if required and profile != "windows_miniqmt_single":
        raise RuntimeError(
            "MT_AUDIT_HMAC_REQUIRED=1 但 MT_AUDIT_HMAC_KEY 未设置，"
            "审计完整性验证为强制要求，拒绝静默跳过。"
        )
    _hmac_key_missing_warned = True
    logger.warning(
        "SEC-A01: MT_AUDIT_HMAC_KEY 未设置，审计签名验证已禁用。"
        "Windows MiniQMT 发行版使用本地 SHA-256 哈希链；传统远端部署请设置此环境变量。"
    )


# D-08 收敛 (2026-05-08): 脱敏注册表与函数全部委托到 ``common.sanitization``,
# 本模块不再维护独立的 SENSITIVE_DICT_KEYS / sanitize_dict 实现.
# 历史符号保留 re-export, 老调用方 ``from common.audit import sanitize_dict``
# 仍可工作.
from my_trader_pkg.env_utils import env_bool, env_str, env_str_raw
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir

from my_trader_pkg.common.sanitization import (
    PARTIAL_MASK_KEYS as PARTIAL_MASK_DICT_KEYS,
)
from my_trader_pkg.common.sanitization import (
    SENSITIVE_KEYS_REGISTRY as SENSITIVE_DICT_KEYS,
)
from my_trader_pkg.common.sanitization import (
    _sanitize_audit_args as _sanitize_args,
)
from my_trader_pkg.common.sanitization import (
    sanitize_dict,
)

if sys.platform == "win32":
    import msvcrt as _msvcrt

    def _flock_ex(fd: int, lock_size: int = 1) -> bool:
        try:
            _msvcrt.locking(fd, _msvcrt.LK_LOCK, lock_size)
            return True
        except OSError:
            return False

    def _flock_un(fd: int, lock_size: int = 1) -> None:
        with contextlib.suppress(OSError):
            _msvcrt.locking(fd, _msvcrt.LK_UNLCK, lock_size)

else:
    import fcntl as _fcntl

    def _flock_ex(fd: int, lock_size: int = 0) -> bool:
        try:
            _fcntl.flock(fd, _fcntl.LOCK_EX)
            return True
        except OSError:
            return False

    def _flock_un(fd: int, lock_size: int = 0) -> None:
        with contextlib.suppress(OSError):
            _fcntl.flock(fd, _fcntl.LOCK_UN)


# ── 跨进程文件锁公共 API (AR-03 / CI SPEC R11, 2026-08-27) ─────────────────
# 包域唯一定义点: configs/manager.py 与 lakehouse/online_store_mmap.py 的
# 自写 msvcrt/fcntl 拷贝已收敛到此处 (authority_sources.md 锁选型表)。


def flock_ex(fd: int, lock_size: int = 1) -> bool:
    """排他锁字节原语 (Windows msvcrt / POSIX fcntl). 返回 False = 未取得."""
    return _flock_ex(fd, lock_size)


def flock_un(fd: int, lock_size: int = 1) -> None:
    """释放 flock_ex 取得的锁 (绝不抛)."""
    _flock_un(fd, lock_size)


@contextlib.contextmanager
def exclusive_file_lock(
    lock_path: str | Path,
    *,
    retries: int = 50,
    retry_interval_s: float = 0.1,
    blocking: bool = True,
) -> Iterator[None]:
    """跨进程独占锁 context manager (独立锁文件实现, 锁文件残留无害).

    blocking=False 时只尝试一次，忙或 I/O 故障均抛出，绝不进入临界区。
    Windows 默认语义 = configs/manager._file_lock 原版 (非阻塞重试 50×0.1s 后
    阻塞兜底); POSIX = flock(LOCK_EX), 失败必抛 (宁炸勿默过, 与收敛前两份
    原实现及 lakehouse._lock_fd 同语义)。锁住期间 yield, 退出必释放必关 fd。
    """
    import os

    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
    acquired = False
    try:
        if not blocking:
            # 生命周期所有权调用即时拒绝；不能忙时 yield 无锁临界区。
            if sys.platform == "win32":
                _msvcrt.locking(fd, _msvcrt.LK_NBLCK, 1)
            else:
                _fcntl.flock(fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        elif sys.platform == "win32":
            import msvcrt

            for _ in range(retries):
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(retry_interval_s)
            else:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
        else:
            # 忽略返回值 = 锁失败静默无锁跑临界区, 跨进程互斥消失 (fail-open)
            if not _flock_ex(fd, 0):
                raise OSError(f"flock(LOCK_EX) 获取失败: {lock_path}")
        acquired = True
        yield
    finally:
        try:
            if not acquired:
                pass
            elif sys.platform == "win32":
                os.lseek(fd, 0, os.SEEK_SET)
                with contextlib.suppress(OSError):
                    import msvcrt

                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                _flock_un(fd, 0)
        finally:
            os.close(fd)


def _notify_audit_write_failure(message: str) -> None:
    """审计写失败告警升级 (F-066, 2026-08-16).

    审计链是 post-trade 取证的生命线, 写失败静默断裂必须有人看得见。
    懒加载 alert_notifier 避免启动期依赖; 任何异常一律静默, 永不反向
    影响 fail-open 的审计契约。

    F-A06 (2026-08-16): 告警渠道含同步网络 IO (webhook urlopen 10s / SMTP 30s 超时),
    本函数被 write_audit_log 同步调用且处于 Web 事件循环上 —— 直发会冻结整站。
    改由守护线程异步发送; 线程内异常仍静默。
    """

    def _send() -> None:
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert
        except Exception:
            return
        try:
            send_alert(
                title="audit_write_failed",
                message=message,
                level="error",
                category="audit",
            )
        except Exception as e:
            logger.debug("audit 写失败告警发送失败 (忽略): %s", e)

    with contextlib.suppress(Exception):
        threading.Thread(target=_send, name="audit-write-failure-alert", daemon=True).start()


class AuditWriter:
    """统一审计日志写入器.

    线程安全、跨进程安全（通过文件锁）、支持 HMAC 签名和日志轮转.
    """

    def __init__(
        self,
        log_dir: str | Path = "logs",
        log_name: str = "commands.log",
        max_bytes: int = 100 * 1024 * 1024,
        backup_count: int = 30,
        retention_days: int = 200,
        check_every: int = 100,
        check_interval_s: float = 60.0,
        hmac_key_env: str = _HMAC_KEY_ENV,
        include_trace_id: bool = True,
        success_format: str = "OK/FAIL",
    ) -> None:
        self._log_dir = Path(log_dir)
        self._log_path = self._log_dir / log_name
        self._lock_path = self._log_dir / f"{log_name}.lock"
        self._max_bytes = max_bytes
        self._backup_count = backup_count
        self._retention_days = retention_days
        self._check_every = check_every
        self._hmac_key_env = hmac_key_env
        self._include_trace_id = include_trace_id
        self._success_format = success_format

        self._write_count: int = 0
        self._last_check_ts: float = time.monotonic()
        # LOGS-R1 (2026-09-18): 尺寸检查的时间兜底间隔。计数门槛(check_every 次写入)
        # 对低频写入者会长时间不触发 —— 越阈文件滞停(实测 commands.log 322.7 MB
        # 超 6 倍上限、44 天未轮转)。此兜底保证最迟 check_interval_s 内必查一次尺寸。
        # 构造参数可注入(测试用 0 模拟时间流逝; 生产默认 60s)。
        self._check_interval_s: float = check_interval_s
        self._lock = threading.Lock()
        self._hmac_key: bytes | None = None
        self._hmac_key_loaded: bool = False

    @property
    def path(self) -> Path:
        """返回审计日志文件的绝对路径 (只读)."""
        return self._log_path

    # ── HMAC ──────────────────────────────────────────────────

    def _get_hmac_key(self) -> bytes | None:
        if self._hmac_key_loaded:
            return self._hmac_key
        self._hmac_key_loaded = True
        # HMAC key 只认进程环境(schema audit.hmac_key yaml_path=None, ConfigManager
        # 第二优先级对它仅是 env 镜像回声 —— 测试/运维 delenv 后仍回声旧值会击穿
        # 「无密钥跳过签名」语义, 2026-08-26 MT_STATE_DB 同族, 见 env_str_raw docstring)。
        key_str = env_str_raw(self._hmac_key_env).strip()
        if not key_str:
            return None
        self._hmac_key = key_str.encode("utf-8")
        return self._hmac_key

    def _sign_line(self, line: str) -> str:
        key = self._get_hmac_key()
        if key is None:
            return ""
        return hmac.new(key, line.encode("utf-8"), hashlib.sha256).hexdigest()

    # ── 轮转 ──────────────────────────────────────────────────

    def _maybe_rotate(self) -> None:
        try:
            if not self._log_path.is_file():
                return
            if self._log_path.stat().st_size < self._max_bytes:
                return
            # LV-B1-01 (2026-09-16 并发与判活专项): 轮转 (unlink/rename 链) 此前
            # 只在进程内锁内 —— 双进程 (引擎 ipc_dispatcher 与 web routers/api
            # 各持 commands.log writer) 同时越阈并发轮转互相踩: 备份代永久丢失
            # (双进程探针 3/30 轮复现)。轮转纳入跨进程独占锁 (独立
            # ``.<name>.rotate.lock``, 锁文件残留无害; 名称点前缀不在
            # _cleanup_expired 的 ``{log_name}*`` glob 内, 不会被 200 天清理
            # 误删活锁)。
            self._log_dir.mkdir(parents=True, exist_ok=True)
            with exclusive_file_lock(self._log_dir / f".{self._log_path.name}.rotate.lock"):
                # 锁内二次判定: 对手进程可能已代我们完成轮转
                if not self._log_path.is_file():
                    return
                if self._log_path.stat().st_size < self._max_bytes:
                    return
                oldest = Path(str(self._log_path) + f".{self._backup_count}")
                if oldest.exists():
                    oldest.unlink(missing_ok=True)

                for i in range(self._backup_count - 1, 0, -1):
                    src = Path(str(self._log_path) + f".{i}")
                    dst = Path(str(self._log_path) + f".{i + 1}")
                    if src.exists():
                        src.replace(dst)

                self._log_path.replace(Path(str(self._log_path) + ".1"))
        except Exception as e:
            logger.warning("审计日志轮转异常（不阻塞）: %s", e)

    # ── 清理过期 ──────────────────────────────────────────────

    def _cleanup_expired(self) -> None:
        cutoff = time.time() - self._retention_days * 86400
        try:
            for p in self._log_dir.glob(f"{self._log_path.name}*"):
                if p.is_file() and p.stat().st_mtime < cutoff:
                    p.unlink(missing_ok=True)
        except Exception as e:
            logger.warning("审计日志清理异常: %s", e)

    # ── 写入 ──────────────────────────────────────────────────

    def _write_line(self, line: str, *, raise_on_error: bool = False) -> None:
        # 同进程内全部写操作串行化(审计零丢失硬约束).
        #
        # 旧实现只用本锁守护轮转计数, 真正的文件写 (_write_win32 / _write_posix)
        # 与轮转都在锁外执行, 进程内并发安全完全寄托于 OS 文件锁兜底. 但 OS 文件锁
        # 在重并发下并不能可靠串行同进程的多个句柄: msvcrt LK_LOCK 跨句柄不必然互斥、
        # 失败时退化为 1s 重试甚至超时后照写, 于是多线程并发执行 ``seek 到 EOF +
        # write``, 在 Windows 上 append 非原子 → 两个线程拿到同一 EOF 偏移、后写覆盖
        # 先写 → 审计行静默丢失 (实测 50 线程并发由 50 行丢到 40 行, 连 commands.log
        # 这种合规日志都掉条). 对要上真实资金的系统, 审计/合规日志静默丢条目是生产隐患.
        #
        # 因此把"轮转判定 + 轮转 + 文件写"整体纳入本锁临界区, 进程内严格串行;
        # OS 文件锁继续提供跨进程互斥. 代价是同进程审计写不再并行 —— 审计写频率低、
        # 正确性远重于吞吐, 这是可接受的取舍; 跨进程争抢罕见且短暂.
        #
        # LOGS-R1 修复 (2026-09-18): 计数门槛不再**单独**决定轮转检查时机。
        # 旧实现仅在 ``write_count >= check_every`` 时调 _maybe_rotate, 于是
        # 低频写入者 (写入间隔长) 的越阈文件会长时间不被检查 —— 实测
        # ``commands.log`` 在 322.7 MB (超 max_bytes 6 倍) 处滞停 44 天未轮转。
        # 现改为「计数门槛 OR 距上次检查超过 _check_interval_s」双触发, 保证
        # 无论写入频率高低, 越阈文件最迟在 _check_interval_s 内被轮转。
        now = time.monotonic()
        with self._lock:
            self._write_count += 1
            due_by_count = self._write_count >= self._check_every
            due_by_time = (now - self._last_check_ts) >= self._check_interval_s
            if due_by_count or due_by_time:
                self._write_count = 0
                self._last_check_ts = now
                self._maybe_rotate()
                self._cleanup_expired()

            self._log_dir.mkdir(parents=True, exist_ok=True)

            if sys.platform == "win32":
                self._write_win32(line, raise_on_error=raise_on_error)
            else:
                self._write_posix(line, raise_on_error=raise_on_error)

    @staticmethod
    def _append_hash_chain(payload: dict[str, Any], *, raise_on_error: bool = False) -> None:
        """把已脱敏审计事件写入本地哈希链；默认链失败只告警，不阻断交易。

        raise_on_error=True：告警照发，异常同时上抛 —— 供「审计写不进就拒绝
        数据外发动作」的 fail-closed 调用点使用（AUDIT-8836 C1）。
        """
        try:
            from my_trader_pkg.common.security_hardening import get_audit_hash_chain

            get_audit_hash_chain().append(payload)
        except Exception as exc:
            logger.warning("本地审计哈希链写入失败: %s", exc)
            if raise_on_error:
                raise

    def _write_win32(self, line: str, *, raise_on_error: bool = False) -> None:
        try:
            with open(self._log_path, "a", encoding="utf-8") as f:
                # 跨进程互斥: 所有 writer 一律锁文件首字节 [0,1) 作为互斥点, 必然冲突.
                # 锁与解锁使用同一区域 (均在 pos=0) —— 旧实现锁 [0, file_size) 却在
                # seek 到 EOF 后才解锁, 区域不匹配致 LK_UNLCK 静默失败 (锁实际只能靠
                # 句柄 close 释放), 且每个线程锁不同大小区域, 行为难以推理. 固定 1 字节
                # 区域既简单又对称.
                f.seek(0)
                locked = _flock_ex(f.fileno(), 1)
                try:
                    f.seek(0, 2)
                    f.write(line)
                    f.flush()
                finally:
                    if locked:
                        f.seek(0)
                        _flock_un(f.fileno(), 1)
        except OSError as e:
            logger.warning("审计日志写入异常: %s", e)
            # F-A05 修复 (2026-08-16): 磁盘写失败(磁盘满/只读)必须升级告警,
            # 否则外层 write() 的挂点永远够不到主故障场景。
            _notify_audit_write_failure(f"AuditWriter._write_win32 OSError: {e}")
            if raise_on_error:
                raise

    def _write_posix(self, line: str, *, raise_on_error: bool = False) -> None:
        try:
            with open(self._log_path, "a", encoding="utf-8") as f:
                _flock_ex(f.fileno())
                try:
                    f.write(line)
                    f.flush()
                finally:
                    _flock_un(f.fileno())
        except OSError as e:
            logger.warning("审计日志写入异常: %s", e)
            _notify_audit_write_failure(f"AuditWriter._write_posix OSError: {e}")
            if raise_on_error:
                raise

    # ── 公共接口 ──────────────────────────────────────────────

    def write(
        self,
        event_type: str,
        success: bool,
        args: dict[str, Any] | str = "",
        error: str = "",
        trace_id: str = "",
        *,
        raise_on_error: bool = False,
    ) -> None:
        """写入一条审计记录。

        raise_on_error=True（AUDIT-8836 C1）：告警照发，异常同时上抛 —— 供
        「审计写不进就拒绝数据外发动作」的 fail-closed 调用点使用（如诊断包导出）。
        默认 False 保持既有 fail-open 契约（永不阻断业务，仅告警）。
        与 write_jsonl 的同名参数同义，避免同一个类里两种失败语义。
        """
        try:
            # 兼容两条路径:
            # - args 是 str → 仅做 regex 兜底脱敏 (供已序列化为 JSON 的旧调用方)
            # - args 是 dict → 先递归字段级脱敏再 json.dumps, regex 作二次防线
            #   (旧实现把 dict.__repr__ 单引号字符串喂 regex, 因 pattern 仅匹配
            #    双引号 JSON, 实际无脱敏 → 真敏感字段会写明文进 commands.log)
            if isinstance(args, str):
                args_json = _sanitize_args(args)
            else:
                import json as _json

                args_json = _sanitize_args(
                    _json.dumps(
                        sanitize_dict(args), ensure_ascii=False, default=str, allow_nan=False
                    )
                )
            ts = datetime.now(UTC).isoformat(timespec="milliseconds")
            status = "OK" if success else "FAIL"
            if self._success_format == "True/False":
                status = "True" if success else "False"

            # CMND-04 (anchor-wave3): error 与 args 同口径脱敏 —— 旧实现裸拼,
            # 同一条审计记录两种口径（error 若含 key=value/Bearer/URL 形态明文
            # 落盘且进 hash-chain payload）。权威源 redact_sensitive（M-07）
            # 专为对外可见错误消息而建, 此前未被消费。
            from my_trader_pkg.common.sanitization import redact_kv_secrets, redact_sensitive

            line = f"{ts} | {event_type} | {args_json} | {status}"
            if error:
                # URL/IP（redact_sensitive）+ key=value/Bearer（redact_kv_secrets）双形态
                error = redact_kv_secrets(redact_sensitive(str(error)))
                line += f" | {error}"
            if self._include_trace_id and trace_id:
                line += f" | trace_id={trace_id}"
            sig = self._sign_line(line)
            if sig:
                line += f" | sig={sig}"
            line += "\n"
            self._write_line(line, raise_on_error=raise_on_error)
            self._append_hash_chain(
                {
                    "kind": "audit_line",
                    "timestamp": ts,
                    "event_type": str(event_type),
                    "success": bool(success),
                    "args": args_json,
                    "error": error,
                    "trace_id": trace_id,
                },
                raise_on_error=raise_on_error,
            )
        except Exception as e:
            logger.warning("审计日志构建失败: %s", e)
            # F-066 修复 (2026-08-16): 审计写失败此前仅 logger.warning, 磁盘故障
            # 期间审计链静默断裂、无人可见。fail-open 契约不变 (永不阻断业务),
            # 但必须升级为告警。告警通道自身异常仍静默。
            _notify_audit_write_failure(f"AuditWriter.write 失败: {e}")
            if raise_on_error:
                raise

    def write_jsonl(
        self,
        record: dict[str, Any],
        *,
        already_sanitized: bool = False,
        raise_on_error: bool = False,
        compact: bool = False,
    ) -> None:
        """写入纯 JSON Lines 格式 (D-06 收敛, 2026-05-08).

        供 ConfigManager / HotConfigWatcher 等之前直接 ``open()`` 写
        ``config_audit.jsonl`` 的场景, 走统一文件锁与轮转逻辑.
        record 默认会经过 ``sanitize_dict`` 脱敏后再 JSON 化.

        ``already_sanitized=True`` (审计完整性修复, 2026-06-16)
        ----------------------------------------------------
        调用方已对 record 完成脱敏、**且可能基于该脱敏形态签了 HMAC**
        (如 ``ai_tools.audit`` 的 ``ai_decision.jsonl``):此处不再二次脱敏。
        因 ``sanitize_account`` / ``sanitize_client_order_id`` / order_id
        的 partial-mask 等脱敏函数**非幂等**,二次脱敏会改变已签名的 args
        字段,使落盘 record 与签名不一致 → ``verify_record`` 对所有含
        account_id / order_id / cl_ord_id 的订单审计记录恒判篡改(False),
        审计链防篡改能力对最关键的订单记录失效。

        ``raise_on_error=True`` (LOGS-R1 独立审计 P1 修复, 2026-09-18)
        -------------------------------------------------------------
        默认 False 保持既有 fail-open 契约(永不阻断业务, 仅告警)。
        但 ``dyn_audit.DynAuditEmitter.emit`` 依赖**捕获异常**来累加其
        ``_write_fail_count`` 健康计数 —— 收敛到本类后异常被内层吞掉,
        该计数在磁盘满/权限故障下恒为 0, 可观测性丢失。
        调用方需要失败可见时传 True: 告警照发, 异常同时上抛。
        """
        try:
            import json as _json

            sanitized = record if already_sanitized else sanitize_dict(record)
            if compact:
                # 取证链沿用「紧凑分隔符」既定设计：委托到本类后曾被静默改成带空格，
                # 由 tests/test_dyn_audit_killers_s1.py::test_write_compact_json_format 钉住。
                line = (
                    _json.dumps(
                        sanitized,
                        ensure_ascii=False,
                        default=str,
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    + "\n"
                )
            else:
                line = (
                    _json.dumps(sanitized, ensure_ascii=False, default=str, allow_nan=False) + "\n"
                )
            self._write_line(line)
            self._append_hash_chain({"kind": "audit_jsonl", "record": sanitized})
        except Exception as e:
            logger.warning("JSONL 审计写入异常: %s", e)
            _notify_audit_write_failure(f"AuditWriter.write_jsonl 失败: {e}")
            if raise_on_error:
                raise

    def write_async(
        self,
        event_type: str,
        success: bool,
        args: dict[str, Any] | str = "",
        error: str = "",
        trace_id: str = "",
        *,
        event_loop: Any = None,
    ) -> None:
        if event_loop is not None and event_loop.is_running():
            try:
                event_loop.run_in_executor(
                    None,
                    self.write,
                    event_type,
                    success,
                    args,
                    error,
                    trace_id,
                )
                return
            except RuntimeError:
                logger.debug("事件循环不可用，审计回退同步写入: %r", event_type, exc_info=True)
                pass
        self.write(event_type, success, args, error, trace_id)


DEFAULT_AUDIT_WRITER = AuditWriter()
"""模块级默认实例，向后兼容直接调用的旧代码."""


def verify_audit_line(line: str, *, hmac_key_env: str = _HMAC_KEY_ENV) -> bool:
    """离线验证审计日志行的 HMAC-SHA256 签名.

    从 ``web_monitor/audit_log.py`` 的 ``verify_audit_log_line`` 收敛而来，
    提供唯一权威的签名行解析 + HMAC 验证实现.

    签名行格式: ``<payload> | sig=<hex_signature>``

    Parameters
    ----------
    line : str
        待验证的审计日志行（含换行符可接受）
    hmac_key_env : str
        HMAC 密钥环境变量名，默认 ``MT_AUDIT_HMAC_KEY``

    Returns
    -------
    bool
        True 表示签名验证通过；密钥未设置时返回 True（未启用签名模式）
    """
    from my_trader_pkg.env_utils import env_str_raw

    # 与 _get_hmac_key 同源(进程环境唯一事实源): verify 侧若被 ConfigManager
    # 镜像回声, 会出现「sign 无 key、verify 读到 key」的判定分叉。
    key_str = env_str_raw(hmac_key_env, "").strip()
    if not key_str:
        # A-01 修复：无密钥时打印启动告警，而非静默返回 True
        _warn_hmac_key_missing()
        return True
    line = line.rstrip("\n")
    if " | sig=" not in line:
        return False
    parts = line.rsplit(" | sig=", 1)
    if len(parts) != 2:
        return False
    payload, claimed_sig = parts
    expected_sig = hmac.new(
        key_str.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected_sig, claimed_sig)


# G-02 收敛 (2026-05-08 v5): 集中 commands.log 配置, 避免 client_lifecycle 与
# web_monitor 各自实例化时 max_bytes/backup_count/retention_days 漂移.
# 按 success_format 分桶缓存 — trading engine 用 "True/False", web monitor 用
# "OK/FAIL", 同进程内若同时使用两侧, 各自得到独立 writer, 但 max_bytes 等
# 文件管理参数仍来自统一 env source.
_COMMANDS_WRITER_CACHE: dict[str, AuditWriter] = {}
_COMMANDS_WRITER_LOCK = threading.Lock()


_CONFIG_AUDIT_WRITER: AuditWriter | None = None
_CONFIG_AUDIT_LOCK = threading.Lock()


_RISK_AUDIT_WRITER: AuditWriter | None = None
_RISK_AUDIT_LOCK = threading.Lock()


def get_risk_audit_writer() -> AuditWriter:
    """返回集中配置的 ``risk_audit.jsonl`` AuditWriter 实例.

    供 ``InMemoryAuditLog`` / RiskRuleEngine / ComplianceLimits 等风控组件
    在 ``MT_AUDIT_RISK_AUDIT_PERSIST=1`` 时把每条审计条目落盘.复用 commands.log
    的文件锁/轮转/HMAC 体系，写入纯 JSONL 格式.

    历史路径: ``logs/risk_audit.jsonl``; 可通过 ``MT_WEB_LOG_DIR`` 环境变量
    重定向.
    """
    global _RISK_AUDIT_WRITER
    if _RISK_AUDIT_WRITER is not None:
        return _RISK_AUDIT_WRITER
    with _RISK_AUDIT_LOCK:
        writer: AuditWriter | None = _RISK_AUDIT_WRITER
        if writer is not None:
            return writer
        # R-11 收敛 (2026-05-09): env_int / os.environ 迁 ConfigManager 单源.
        # 注: 历史 max_bytes / check_every 默认值 (50MB / 500) 与 schema 默认 (100MB / 100)
        # 不一致, 这里维持历史默认作为代码层 fallback (当 schema 未显式覆盖时使用).
        from my_trader_pkg.configs import get_config

        _r11_cfg = get_config()
        log_dir = _r11_cfg.get_str("web.log_dir", "").strip()
        if not log_dir:
            log_dir = str(runtime_log_dir(root=Path(__file__).resolve().parents[2]))
        _RISK_AUDIT_WRITER = AuditWriter(
            log_dir=log_dir,
            log_name="risk_audit.jsonl",
            max_bytes=_r11_cfg.get_int("audit.max_bytes", 50 * 1024 * 1024),
            backup_count=_r11_cfg.get_int("audit.backup_count", 30),
            retention_days=_r11_cfg.get_int("audit.retention_days", 200),
            check_every=_r11_cfg.get_int("audit.check_every", 500),
        )
        return _RISK_AUDIT_WRITER


def get_config_audit_writer() -> AuditWriter:
    """返回集中配置的 ``config_audit.jsonl`` AuditWriter 实例 (D-06).

    供 ConfigManager / HotConfigWatcher 写入配置变更审计.使用与
    ``commands.log`` 同样的文件锁/轮转/HMAC 体系, 但写入纯 JSONL 格式
    (调用方使用 ``writer.write_jsonl(record)``).

    历史路径: ``logs/config_audit.jsonl`` (相对项目根); 可通过 ``MT_WEB_LOG_DIR``
    环境变量重定向.
    """
    global _CONFIG_AUDIT_WRITER
    if _CONFIG_AUDIT_WRITER is not None:
        return _CONFIG_AUDIT_WRITER
    with _CONFIG_AUDIT_LOCK:
        writer: AuditWriter | None = _CONFIG_AUDIT_WRITER
        if writer is not None:
            return writer
        # R-11 收敛 (2026-05-09): env_int / os.environ 迁 ConfigManager.
        # 注意: ConfigManager._audit_log → get_config_audit_writer 自循环;
        # 这里调 get_config() 只触发 ConfigManager 单例 lazy init,
        # 后续 set/_audit_log 才会循环 — 一次性初始化无问题.
        from my_trader_pkg.configs import get_config

        _r11_cfg = get_config()
        log_dir = _r11_cfg.get_str("web.log_dir", "").strip()
        if not log_dir:
            log_dir = str(runtime_log_dir(root=Path(__file__).resolve().parents[2]))
        _CONFIG_AUDIT_WRITER = AuditWriter(
            log_dir=log_dir,
            log_name="config_audit.jsonl",
            max_bytes=_r11_cfg.get_int("audit.max_bytes", 50 * 1024 * 1024),
            backup_count=_r11_cfg.get_int("audit.backup_count", 30),
            retention_days=_r11_cfg.get_int("audit.retention_days", 200),
            check_every=_r11_cfg.get_int("audit.check_every", 500),
        )
        return _CONFIG_AUDIT_WRITER


def get_commands_audit_writer(
    *,
    success_format: str = "True/False",
) -> AuditWriter:
    """返回集中配置的 commands.log AuditWriter 实例.

    所有需要写 ``commands.log`` 的调用方（``client_lifecycle`` /
    ``web_monitor`` 等）应通过本工厂获取, 避免各自实例化时配置漂移
    （``max_bytes`` / ``backup_count`` / ``retention_days`` / ``check_every``
    在 D-05 收敛后仍各写一份是 G-02 发现的腐败点）.

    配置来源（按优先级）:
      1. 环境变量 ``MT_AUDIT_*`` (统一 single source)
      2. AuditWriter 类默认值

    Parameters
    ----------
    success_format : str
        ``"True/False"`` 或 ``"OK/FAIL"`` —— 不同 ``success_format`` 返回
        独立缓存实例（写入 commands.log 的格式行为不同, 但文件轮转/保留
        策略相同）.
    """
    cached = _COMMANDS_WRITER_CACHE.get(success_format)
    if cached is not None:
        return cached
    with _COMMANDS_WRITER_LOCK:
        cached = _COMMANDS_WRITER_CACHE.get(success_format)
        if cached is not None:
            return cached
        # R-11 收敛 (2026-05-09): env_int / os.environ 迁 ConfigManager.
        from my_trader_pkg.configs import get_config

        _r11_cfg = get_config()
        log_dir = _r11_cfg.get_str("web.log_dir", "").strip()
        if not log_dir:
            log_dir = str(runtime_log_dir(root=Path(__file__).resolve().parents[2]))
        writer = AuditWriter(
            log_dir=log_dir,
            log_name="commands.log",
            max_bytes=_r11_cfg.get_int("audit.max_bytes", 50 * 1024 * 1024),
            backup_count=_r11_cfg.get_int("audit.backup_count", 30),
            retention_days=_r11_cfg.get_int("audit.retention_days", 200),
            check_every=_r11_cfg.get_int("audit.check_every", 500),
            success_format=success_format,
        )
        # A-01 修复：首次创建 writer 时检查 HMAC 密钥，缺失则告警
        # env_str_raw: 与 _get_hmac_key 同源(进程环境), 防 ConfigManager 镜像回声误告警
        if not env_str_raw(_HMAC_KEY_ENV):
            _warn_hmac_key_missing()
        _COMMANDS_WRITER_CACHE[success_format] = writer
        return writer


class InMemoryAuditLog:
    """内存环形审计日志（收敛 liquidity_risk_monitor / investment_restrictions 重复实现）.

    线程安全，自动截断，可选持久化到文件.

    持久化模式（架构改进 #1, 2026-05-09）::

        # 默认仅内存（向后兼容）
        log = InMemoryAuditLog()

        # 显式指定文件路径 → 走该路径的独立 AuditWriter
        log = InMemoryAuditLog(file_path="logs/my_audit.jsonl")

        # 走全局 risk_audit.jsonl（共享 HMAC/轮转/文件锁配置）
        log = InMemoryAuditLog(persistent=True)

        # 全局开关：MT_AUDIT_RISK_AUDIT_PERSIST=1 时所有 InMemoryAuditLog 默认持久化
    """

    def __init__(
        self,
        max_entries: int | None = None,
        trim_to: int | None = None,
        file_path: str | None = None,
        *,
        persistent: bool | None = None,
    ) -> None:
        # P2-06 收敛 (2026-05-10): max_entries / trim_to 从 ConfigManager 读取，
        # 消除 risk_rule_engine / conditional_orders / compliance_limits 等 4 处
        # 硬编码 ``max_entries=10000, trim_to=5000``.
        if max_entries is None:
            try:
                from my_trader_pkg.configs import get_config

                max_entries = get_config().get_int("audit.max_entries", 10000)
            except Exception:
                max_entries = 10000
        if trim_to is None:
            try:
                from my_trader_pkg.configs import get_config

                trim_to = get_config().get_int("audit.trim_to", 5000)
            except Exception:
                trim_to = max_entries // 2
        self._log: list[dict[str, object]] = []
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._trim_to = trim_to
        self._file_path = file_path

        if persistent is None:
            # R-11 收敛 (2026-05-09): os.environ → ConfigManager (audit.risk_audit_persist).
            persistent = env_bool("MT_AUDIT_RISK_AUDIT_PERSIST")
        self._writer: AuditWriter | None = None
        if file_path:
            try:
                p = Path(file_path)
                self._writer = AuditWriter(
                    log_dir=str(p.parent) if str(p.parent) else "logs",
                    log_name=p.name,
                )
            except Exception as e:
                logger.warning("InMemoryAuditLog 文件 writer 初始化失败 (%s): %s", file_path, e)
        elif persistent:
            try:
                self._writer = get_risk_audit_writer()
            except Exception as e:
                logger.warning("InMemoryAuditLog 全局 risk_audit writer 初始化失败: %s", e)

    def record(
        self,
        level: str,
        instrument_id: str,
        messages: list[str],
        **extra: object,
    ) -> None:
        """记录一条审计.

        Parameters
        ----------
        level : str
            审计级别 (INFO / WARN / VIOLATION / TRIGGERED 等).
        instrument_id : str
            标的代码.
        messages : list[str]
            审计消息列表.
        **extra
            额外字段合并到条目顶层 (如 ``rule="x"``, ``event="TRIGGERED"``).
            重名时 extra 不覆盖核心字段, 让审计存储侧字段名稳定.
        """
        entry: dict[str, object] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": level,
            "instrument_id": instrument_id,
            "messages": messages,
        }
        if extra:
            for k, v in extra.items():
                if k not in entry:
                    entry[k] = v
        with self._lock:
            self._log.append(entry)
            if len(self._log) > self._max_entries:
                self._log = self._log[-self._trim_to :]
        if self._writer is not None:
            try:
                self._writer.write_jsonl(entry)
            except Exception as e:
                logger.warning("InMemoryAuditLog 持久化写入失败: %s", e)

        # B4 动态审计双写：同步发 dyn_audit AUDIT_LOG_ENTRY 事件（断点 9 修复）
        try:
            from my_trader_pkg.common.dyn_audit import CAT_RISK, get_dyn_audit_emitter

            # CMNA-08 (anchor-wave3): 原实现 severity 映射把 ERROR/CRITICAL/
            # VIOLATION 全部降级为 WARN（观测事件流语义降级）；且 except 完全
            # 无痕。改为透传对应档 + 失败留 debug。
            _sev_map = {
                "INFO": "INFO",
                "WARN": "WARN",
                "WARNING": "WARN",
                "ERROR": "ERROR",
                "CRITICAL": "CRITICAL",
                "VIOLATION": "CRITICAL",
            }
            get_dyn_audit_emitter().emit(
                category=CAT_RISK,
                event="AUDIT_LOG_ENTRY",
                severity=_sev_map.get(str(level).upper(), "WARN"),
                payload={
                    "level": level,
                    "instrument_id": instrument_id,
                    "messages": messages[:3],
                },
            )
        except Exception:
            # dyn_audit 故障不阻塞审计主路径，但不得无痕（CMNA-08）
            logger.debug("InMemoryAuditLog dyn_audit 双写失败 (non-fatal)", exc_info=True)

    def get_entries(self, limit: int = 100) -> list[dict[str, object]]:
        with self._lock:
            return list(self._log[-limit:])

    def clear(self) -> None:
        with self._lock:
            self._log.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._log)


__all__ = [
    "DEFAULT_AUDIT_WRITER",
    "PARTIAL_MASK_DICT_KEYS",
    "SENSITIVE_DICT_KEYS",
    "AuditWriter",
    "InMemoryAuditLog",
    "build_worm_object_key",
    "file_sha256",
    "get_commands_audit_writer",
    "get_config_audit_writer",
    "get_risk_audit_writer",
    "sanitize_dict",
    "verify_audit_line",
]


def file_sha256(path: str | Path) -> str:
    """C-15 修复：WORM 共享哈希函数.

    旧实现分别在 ``audit_worm_uploader.py`` 和 ``audit_worm_verifier.py``
    中重复定义。统一到 ``common/audit.py`` 作为唯一权威源.
    """
    import hashlib

    with open(path, "rb") as f:
        h = hashlib.sha256()
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
        return h.hexdigest()


def build_worm_object_key(date_str: str) -> str:
    """C-15 修复：WORM 对象键构建函数.

    旧实现分别在 ``audit_worm_uploader.py`` 和 ``audit_worm_verifier.py``
    中重复定义。统一到 ``common/audit.py`` 作为唯一权威源.
    """
    prefix = env_str("MT_WORM_OBJECT_PREFIX", "audit/huaxin/").rstrip("/") + "/"
    return f"{prefix}audit_hash_chain_{date_str}.jsonl.gz"
