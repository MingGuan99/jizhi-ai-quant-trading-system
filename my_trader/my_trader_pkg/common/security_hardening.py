"""项 5（2026-05-08）：安全加固奠基模块.

集中放置单机 Windows MiniQMT 实盘所需的安全边界，让上层调用方走统一接口；
凭证读取必须使用 Windows Credential Manager（keyring/DPAPI），缺失时拒绝启动。

涵盖：

A. **审计日志哈希链（框架策略事件完整性）**
   - :class:`AuditHashChain` 给每条审计记录附加 ``prev_hash + content_hash``，
     形成不可篡改链；运维篡改单条会让后续链断裂可被 verifier 捕获.
   - 单机模式：本地 SHA-256 链 + JSON Lines 落盘，仅记录框架策略事件；
     MiniQMT 委托、成交和资金流水仍以券商服务器记录为准，不把本地链当作交易凭证。

B. **TLS 证书 pinning（柜台 TCP 通道）**
   - :func:`verify_tls_pin` 接受 server cert SHA-256，与配置 ``HUAXIN_TRADER_TLS_PINS``
     白名单比对；不匹配 fail-closed.
   - 配置来源：证书指纹白名单；只对接证书指纹比对，未集成到柜台 SDK
     （SDK 是 C++ TORA，TLS 通道由其内部封装，需要 hook 点）.

C. **凭证管理（Windows Credential Manager / DPAPI）**
   - :func:`get_credential` 只从 keyring 读取；Windows keyring 后端由 DPAPI 保护。
     读取失败、缺失或空值一律抛异常，禁止环境变量、配置文件、Vault 或 KMS fallback；
     使用 ``bytearray.zeroize()`` 确保缓冲区在使用后清零。

复用 nautilus_trader 原生能力：
    NT 没有这三方面的标准实现；本模块完全自研，与 NT 的策略/数据/执行
    路径正交，可独立演进.

环境变量
--------
- ``MT_AUDIT_HASH_CHAIN_ENABLED``：默认 "1"，启用哈希链.
- ``MT_AUDIT_HASH_CHAIN_PATH``：链文件落盘路径，默认 ``logs/audit_hash_chain.jsonl``.
- ``HUAXIN_TRADER_TLS_PINS``：逗号分隔的允许证书 SHA-256 指纹.
- 凭证服务名固定为 ``MynautilusTrader``，凭证名使用 keyring 条目的用户名。
- 单机个人实盘不启用 Vault、KMS 或远端 WORM；这些机构设施不属于本通道启动门禁。
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import platform
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Self

from my_trader_pkg.env_utils import env_bool, env_str, env_truthy_strict_one

logger = logging.getLogger(__name__)


def _windows_keyring_available() -> bool:
    """只认可 Windows Credential Manager 的 keyring 后端。"""
    if platform.system() != "Windows":
        return False
    backend: Any | None = None
    try:
        import keyring

        backend = keyring.get_keyring()
    except Exception as exc:
        logger.debug("Windows keyring 后端不可用: %s", type(exc).__name__)
        backend = None
    if backend is None:
        return False
    backend_type = type(backend)
    return (
        backend_type.__name__ == "WinVaultKeyring"
        and backend_type.__module__ == "keyring.backends.Windows"
    )


# ─────────────────────────────────────────────────────────────────────────────
# A. AuditHashChain：审计日志哈希链
# ─────────────────────────────────────────────────────────────────────────────


class AuditHashChain:
    """审计日志哈希链：每条记录绑定 ``prev_hash``，形成不可篡改链.

    设计：
      - 每条 ``record`` = ``{ts, payload, prev_hash}``，hash 为 SHA-256(canonical JSON)；
      - ``prev_hash`` 是上一条记录的 hash，首条为全零；
      - ``append(record)`` 由线程锁 + sidecar 文件锁保护，跨进程追加不丢链；
      - ``verify(file_path)`` 离线验证整链，发现断裂返回 (False, [violations]).

    生产部署：单机个人实盘保留本地链供框架事件排障；不将其当作券商成交凭证。
    """

    GENESIS_PREV_HASH = "0" * 64

    # T-06 (2026-09-24): 尾读扫描窗口 (字节). 审计单行实测 < 4KB,
    # 64KB 足以覆盖最后一条记录且留足余量; 从尾部读这么多即可拿到
    # 最后一条完整行, 不必全文件扫描.
    _TAIL_SCAN_BYTES = 64 * 1024

    def __init__(self, path: Path | str | None = None) -> None:
        self._enabled = env_bool("MT_AUDIT_HASH_CHAIN_ENABLED", True)
        self._path = (
            Path(path)
            if path
            else Path(env_str("MT_AUDIT_HASH_CHAIN_PATH", "logs/audit_hash_chain.jsonl"))
        )
        self._lock = threading.Lock()
        self._prev_hash: str = self.GENESIS_PREV_HASH
        if self._enabled:
            self._init_from_disk()

    def _init_from_disk(self) -> None:
        """从已有链文件恢复 ``prev_hash``."""
        try:
            if not self._path.exists():
                self._path.parent.mkdir(parents=True, exist_ok=True)
                return
            # 2026-10-05 L3 修复（T-06 同根、init 侧漏改）：本函数原先**全文件逐行扫描**，
            # 而链文件 append-only 无界增长（本机实测主树 75MB / gate 树 177MB）⇒ 仅
            # 构造 AuditHashChain 就要把整条链 JSON 解析一遍，满载下 L3 分片 pytest-5y
            # 实测超时被杀树（卡在 security_hardening.py:119 _init_from_disk）。
            # 本函数只需要**最后一条**的 hash ⇒ 复用 append 侧已有的 O(1) 尾读
            # ``_read_last_hash()``（仅读尾部 _TAIL_SCAN_BYTES；尾块内无完整行时自动
            # 回退全扫），与旧实现语义逐字节一致，正确性优先于性能。
            self._prev_hash = self._read_last_hash()
            logger.info(
                "[安全加固/A] AuditHashChain 已从磁盘恢复，prev_hash=%s...",
                self._prev_hash[:16],
            )
        except Exception:
            logger.exception("[安全加固/A] AuditHashChain 初始化恢复失败 (non-fatal)")

    @staticmethod
    def _compute_hash(prev_hash: str, payload_canonical: str) -> str:
        h = hashlib.sha256()
        h.update(prev_hash.encode("ascii"))
        h.update(b"\x00")  # 分隔符防止 prefix 攻击
        h.update(payload_canonical.encode("utf-8"))
        return h.hexdigest()

    def append(self, payload: dict[str, Any]) -> str | None:
        """追加一条审计记录，返回新 hash；启用失败时返回 None."""
        if not self._enabled:
            return None
        try:
            payload_canonical = json.dumps(
                payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
            with self._lock, self._exclusive_file_lock():
                # 每次在跨进程锁内重读尾 hash，避免多个进程各自沿旧内存水位追加。
                self._prev_hash = self._read_last_hash()
                cur_hash = self._compute_hash(self._prev_hash, payload_canonical)
                entry = {
                    "prev_hash": self._prev_hash,
                    "payload": payload,
                    "hash": cur_hash,
                }
                with self._path.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n")
                    f.flush()
                    with contextlib.suppress(OSError):
                        import os

                        os.fsync(f.fileno())
                self._prev_hash = cur_hash
                return cur_hash
        except Exception:
            logger.exception("[安全加固/A] AuditHashChain.append 失败")
            return None

    def _read_last_hash(self) -> str:
        """在追加锁内读取当前文件尾 hash。

        T-06 (2026-09-24, P0 七件套): O(N) 全扫 → O(1) 尾读。

        事故背景: 审计链 append-only，文件随运行时长无界增长。旧实现每次
        ``append()`` 都从头逐行扫描整个文件只为拿最后一条的 hash —— 写路径
        被读放大拖成 O(N)，长时间运行后单次 append 耗时可达秒级，拖慢所有
        走审计的调用点 (下单/风控/审批留痕)。

        修复: ``seek`` 到文件尾向前读有限块 (``_TAIL_SCAN_BYTES``)，在块内
        从后向前找最后一个**完整非空行**并解析其 hash。仅当尾块内无完整行
        (单条记录异常巨大 / 文件极短被截断) 才回退到旧的全扫 —— 保证任何
        情况下 hash 结果与旧实现**逐字节一致** (正确性优先于性能)。
        """
        if not self._path.exists():
            return self.GENESIS_PREV_HASH
        try:
            size = self._path.stat().st_size
        except OSError:
            return self.GENESIS_PREV_HASH
        if size == 0:
            return self.GENESIS_PREV_HASH
        # 尾块读取: 从尾部最多读 _TAIL_SCAN_BYTES 字节
        start = max(0, size - self._TAIL_SCAN_BYTES)
        try:
            with self._path.open("rb") as handle:
                handle.seek(start)
                tail = handle.read()
        except OSError:
            return self.GENESIS_PREV_HASH
        text = tail.decode("utf-8", errors="replace")
        # 从后向前找最后一个完整非空行 (尾块起点可能截断首行 ⇒ 若 start>0
        # 丢弃第一段不完整内容, 避免解析半个 JSON)
        lines = text.split("\n")
        if start > 0 and lines:
            lines = lines[1:]  # 丢弃可能被截断的首行
        for raw in reversed(lines):
            if not raw.strip():
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                logger.debug("尾块行非 JSON，跳过继续回溯: %r", raw[:64], exc_info=True)
                continue
            h = obj.get("hash")
            if isinstance(h, str):
                return h
        # 尾块内无可用行 (异常场景): 回退全扫, 语义与旧实现一致
        if start > 0:
            return self._read_last_hash_fullscan()
        return self.GENESIS_PREV_HASH

    def _read_last_hash_fullscan(self) -> str:
        """全扫兜底 (仅当尾块无完整行时调用); 语义 = T-06 之前的实现。"""
        last_hash = self.GENESIS_PREV_HASH
        with self._path.open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                with contextlib.suppress(json.JSONDecodeError):
                    last_hash = json.loads(line).get("hash", last_hash)
        return last_hash

    @contextlib.contextmanager
    def _exclusive_file_lock(self) -> Iterator[None]:
        """跨平台 sidecar 锁；锁文件残留本身不承载业务状态。"""
        from my_trader_pkg.common.audit import exclusive_file_lock

        self._path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self._path.with_name(f".{self._path.name}.lock")
        with exclusive_file_lock(lock_path):
            yield

    @staticmethod
    def verify(path: Path | str) -> tuple[bool, list[str]]:
        """离线验证整链；返回 (is_valid, violations).

        每行重新计算 hash 与文件存储的 hash 比对；
        prev_hash 与上一条 hash 必须严格相等.
        """
        violations: list[str] = []
        try:
            p = Path(path)
            if not p.exists():
                return False, [f"文件不存在: {path}"]
            expected_prev = AuditHashChain.GENESIS_PREV_HASH
            with p.open("r", encoding="utf-8") as f:
                for line_no, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        violations.append(f"line {line_no}: JSON 解析失败")
                        continue
                    if entry.get("prev_hash") != expected_prev:
                        violations.append(
                            f"line {line_no}: prev_hash 不连续 expected={expected_prev[:16]}... "
                            f"actual={entry.get('prev_hash', '')[:16]}..."
                        )
                    payload_canonical = json.dumps(
                        entry.get("payload", {}),
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    recomputed = AuditHashChain._compute_hash(
                        entry.get("prev_hash", expected_prev),
                        payload_canonical,
                    )
                    if recomputed != entry.get("hash"):
                        violations.append(
                            f"line {line_no}: hash 不匹配 expected={recomputed[:16]}... "
                            f"actual={(entry.get('hash') or '')[:16]}... 可能被篡改"
                        )
                    expected_prev = entry.get("hash", expected_prev)
        except Exception as e:
            violations.append(f"verify 异常: {e}")
        return len(violations) == 0, violations


_audit_chain: AuditHashChain | None = None
_audit_chain_lock = threading.Lock()


def get_audit_hash_chain() -> AuditHashChain:
    """单例 AuditHashChain getter."""
    global _audit_chain
    if _audit_chain is None:
        with _audit_chain_lock:
            if _audit_chain is None:
                _audit_chain = AuditHashChain()
    return _audit_chain


# ─────────────────────────────────────────────────────────────────────────────
# B. TLS pinning
# ─────────────────────────────────────────────────────────────────────────────


def _load_tls_pins() -> set[str]:
    raw = env_str("HUAXIN_TRADER_TLS_PINS", "").strip()
    if not raw:
        return set()
    return {p.strip().lower() for p in raw.split(",") if p.strip()}


def verify_tls_pin(server_cert_der: bytes) -> bool:
    """对照 ``HUAXIN_TRADER_TLS_PINS`` 白名单验证服务端证书指纹.

    Parameters
    ----------
    server_cert_der : bytes
        服务端证书 DER 编码（x509 raw bytes）.

    Returns
    -------
    bool
        True 表示指纹在白名单内（或白名单为空时跳过校验）；False 表示拒绝.

    生产集成路径（详见 :func:`tls_pin_via_proxy_check` 文档）：
      - 由于 TORA SDK 内部封装 TLS，不暴露 ``OnTlsHandshake``，本系统采用
        **网络层旁路验证**：登录前主动建一次 SSL 连接到柜台前置端口，抓
        证书并调本函数 pin 验证；不通过即 fail-closed 阻断 SDK 登录.
    """
    pins = _load_tls_pins()
    if not pins:
        # M-49 fix: 生产环境 pins 为空时 fail-closed，非生产环境保持 WARNING + True
        # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
        if env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") or env_truthy_strict_one(
            "XTQUANT_ALLOW_LIVE_TRADING"
        ):
            logger.critical(
                "[安全加固/B] 生产环境 HUAXIN_TRADER_TLS_PINS 未配置，TLS pinning fail-closed"
            )
            return False
        logger.warning(
            "[安全加固/B] HUAXIN_TRADER_TLS_PINS 未配置，跳过 TLS pinning 验证 (生产环境必须设置)"
        )
        return True
    fp = hashlib.sha256(server_cert_der).hexdigest().lower()
    if fp in pins:
        return True
    logger.critical(
        "[安全加固/B] TLS 证书指纹拒绝: actual=%s, allowed=%s",
        fp,
        sorted(pins),
    )
    return False


def tls_pin_via_proxy_check(host: str, port: int, timeout: float = 5.0) -> bool:
    """收尾 3（2026-05-08）：登录前 TLS pinning 旁路验证.

    工程现实：华鑫 TORA SDK 是闭源 C++，TLS 通道由其内部封装，没给上层
    暴露 ``OnTlsHandshake`` 回调.直接 hook OpenSSL 函数（LD_PRELOAD）跨平
    台 + 跨 Python/Rust/C++ 的成本极高且生产稳定性差.

    本函数采用**旁路验证**思路：

    1. 主进程在调 ``trader.login()`` 之前，先用标准 ``ssl`` 库建一次到
       同一前置 ``host:port`` 的 SSL 连接，``getpeercert(binary_form=True)``
       拿 DER；
    2. 调 :func:`verify_tls_pin` 比对白名单；
    3. 通过则继续 SDK 登录；不通过则 ``RuntimeError``（fail-closed），
       禁止 SDK 走 TLS 通道（因为 SDK 内部连同一 host:port 时拿到的证书
       与本函数取得的证书在标准网络栈下应一致）.

    限制：
      - 假设柜台前置端口在 SDK 登录与本函数之间不会**变更证书**（一般运维
        证书轮换通过短暂双证书并存来过渡，本旁路策略需配合证书白名单更新流程）；
      - 不能防御 SDK 内部 TLS 实现使用了不同 SNI 或 ALPN 导致拿到不同
        证书的情况；这种"高级 MITM"场景需要真正的 OnHandshake hook
        （列入下一阶段 backlog）.

    Returns
    -------
    bool
        True 表示证书指纹通过；False 表示拒绝（调用方应阻断 SDK 登录）.
    """
    import socket
    import ssl

    try:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False  # 我们只做指纹比对，不做 CN 校验
        ctx.verify_mode = ssl.CERT_NONE  # 旁路获取证书；后续由 verify_tls_pin 验证
        with socket.create_connection((host, port), timeout=timeout) as sock:  # noqa: SIM117  # TLS 指纹旁路验证安全代码,保留嵌套 with 结构便于审计,不合并
            with ctx.wrap_socket(sock, server_hostname=host) as ssock:
                der = ssock.getpeercert(binary_form=True)
                if not der:
                    logger.critical(
                        "[安全加固/B] TLS 旁路验证：无法获取证书 host=%s:%d",
                        host,
                        port,
                    )
                    return False
                ok = verify_tls_pin(der)
                if ok:
                    logger.info("[安全加固/B] TLS pin 旁路验证通过 host=%s:%d", host, port)
                return ok
    except Exception as e:
        logger.critical(
            "[安全加固/B] TLS 旁路验证异常 fail-closed: host=%s:%d error=%s",
            host,
            port,
            e,
        )
        return False


def enforce_tls_pin_before_login(host: str, port: int) -> None:
    """收尾 3：TLS pin 强制门控.

    在 ``trader.login()`` 之前调用；不通过抛 ``RuntimeError`` 阻断登录.
    白名单为空时：生产环境 fail-closed 阻断登录，非生产环境记 warning 放行.
    """
    pins = _load_tls_pins()
    if not pins:
        # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
        if env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") or env_truthy_strict_one(
            "XTQUANT_ALLOW_LIVE_TRADING"
        ):
            raise RuntimeError(
                f"[安全加固/B] 生产环境 HUAXIN_TRADER_TLS_PINS 未配置，禁止登录 host={host}:{port}; "
                f"请配置 HUAXIN_TRADER_TLS_PINS 环境变量."
            )
        logger.warning(
            "[安全加固/B] enforce_tls_pin_before_login: 白名单空，跳过 (host=%s:%d)",
            host,
            port,
        )
        return
    if not tls_pin_via_proxy_check(host, port):
        raise RuntimeError(
            f"[安全加固/B] TLS pin 验证失败，禁止登录 host={host}:{port}; "
            f"请确认 HUAXIN_TRADER_TLS_PINS 已包含柜台真实证书指纹."
        )


# ─────────────────────────────────────────────────────────────────────────────
# C. 凭证管理（Windows Credential Manager / DPAPI）
# ─────────────────────────────────────────────────────────────────────────────


class CredentialBuffer:
    """敏感凭证 buffer，析构时主动 zeroize.

    Python str 不可变 + 被 GC 后内存 page 仍含明文凭证；
    本类用 ``bytearray`` 让调用方在使用完毕后显式 ``zeroize()`` 清零.
    """

    __slots__ = ("_buf", "_zeroized")

    def __init__(self, value: str | bytes) -> None:
        if isinstance(value, str):
            self._buf = bytearray(value.encode("utf-8"))
        else:
            self._buf = bytearray(value)
        self._zeroized = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self: Any, *_exc: Any) -> None:
        self.zeroize()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.zeroize()

    def as_bytes(self) -> bytes:
        if self._zeroized:
            raise RuntimeError("CredentialBuffer 已 zeroize，禁止再次访问")
        return bytes(self._buf)

    def as_str(self) -> str:
        return self.as_bytes().decode("utf-8", errors="replace")

    def zeroize(self) -> None:
        if self._zeroized:
            return
        for i in range(len(self._buf)):
            self._buf[i] = 0
        self._zeroized = True


def get_credential(
    name: str,
) -> CredentialBuffer:
    """从 Windows Credential Manager 读取凭证，缺失时 fail-closed。

    Parameters
    ----------
    name : str
        Windows Credential Manager 中的凭证名。

    Returns
    -------
    CredentialBuffer
        敏感数据 buffer；调用方使用 ``with`` 或显式 ``zeroize()``。读取失败时抛异常。

    ``name`` 是 Windows 凭据条目的用户名，服务名固定为
    ``MynautilusTrader``。Windows 上 keyring 使用 DPAPI 保护；任何读取失败、
    空值或非 Windows 环境均抛出异常，禁止环境变量/配置文件回退。
    """
    if platform.system() != "Windows":
        raise RuntimeError("[安全加固/C] 个人 MiniQMT 凭证只允许 Windows Credential Manager/DPAPI")
    try:
        import keyring
        from keyring.errors import KeyringError

        raw = keyring.get_password("MynautilusTrader", name)
    except (ImportError, KeyringError, Exception) as exc:
        raise RuntimeError(
            f"[安全加固/C] 无法从 Windows Credential Manager 读取凭证: {name}"
        ) from exc
    if not raw or not raw.strip():
        raise RuntimeError(f"[安全加固/C] 凭证缺失或为空，拒绝启动: {name}")
    return CredentialBuffer(raw)


__all__ = [
    "AuditHashChain",
    "CredentialBuffer",
    "get_audit_hash_chain",
    "get_credential",
    "verify_tls_pin",
]


def security_posture_snapshot(*, deployment_profile: str | None = None) -> dict[str, Any]:
    """返回单机 Windows MiniQMT 的安全姿态；TLS 与凭证读取失败时不可就绪。"""
    # env 读取一律走 env_utils 单一入口（棘轮 code_debt_env_bypass 口径）: 直读
    # os.environ 绕过 ConfigManager 优先级链, 部署侧改名/改落配置即静默漂移。
    # CMND-03 (anchor-wave3): 缺省从 legacy_linux_huaxin 改为 windows_miniqmt_single
    # —— 现发行形态（迅投 MiniQMT 单通道 Windows 终端）。旧缺省使单通道发行态
    # 在 prod 姿态下把 TLS 面报成 tls_pinning=fallback + blocking=[tls_pin_invalid]
    # + ready=false 的**假未就绪**（该 profile 本应 not_applicable_windows_miniqmt，
    # 且全仓无任何启动脚本注入 MT_DEPLOYMENT_PROFILE）。华鑫托管形态显式注入
    # MT_DEPLOYMENT_PROFILE=legacy_linux_huaxin 即恢复原口径。
    deployment_profile = (
        (deployment_profile or env_str("MT_DEPLOYMENT_PROFILE", "windows_miniqmt_single"))
        .strip()
        .lower()
    )
    windows_miniqmt = deployment_profile == "windows_miniqmt_single"
    production = env_str("MT_ENV", "dev").strip().lower() in {"prod", "production"}
    live_mode = env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") or env_truthy_strict_one(
        "XTQUANT_ALLOW_LIVE_TRADING"
    )
    # 实盘门控开启即视同生产；不能通过保留 MT_ENV=dev 绕过强安全依赖。
    production = production or live_mode
    raw_pins = [
        item.strip().lower()
        for item in env_str("HUAXIN_TRADER_TLS_PINS", "").split(",")
        if item.strip()
    ]
    tls_pins_valid = bool(raw_pins) and all(
        len(item) == 64 and all(c in "0123456789abcdef" for c in item) for item in raw_pins
    )
    windows_platform = platform.system() == "Windows"
    keyring_available = _windows_keyring_available()
    blocking: list[str] = []
    if production:
        if not windows_miniqmt and not tls_pins_valid:
            blocking.append("tls_pin_invalid")
        if not windows_platform:
            blocking.append("windows_platform_required")
        if not keyring_available:
            blocking.append("windows_keyring_missing")
    return {
        "schema_version": "security-posture.v1",
        "production": production,
        "live_mode": live_mode,
        # 单机 MiniQMT 的审计权威是本地 SHA-256 哈希链；远端 WORM/HMAC
        # 不属于该发行 profile 的硬依赖。
        "audit_hash_chain": "local_sha256_hash_chain",
        "deployment_profile": deployment_profile,
        "tls_pinning": "not_applicable_windows_miniqmt"
        if windows_miniqmt
        else ("configured" if tls_pins_valid else "fallback"),
        "credential_store": "windows_credential_manager_dpapi"
        if windows_platform and keyring_available
        else "missing",
        "vault": "not_required_personal_windows",
        "kms": "not_required_personal_windows",
        "worm": "not_required_personal_windows",
        "blocking_reasons": sorted(blocking),
        "ready": not blocking,
    }
