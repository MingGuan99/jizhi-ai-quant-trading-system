"""IPC 对等身份验证（P0-01/P0-03 第二阶段, 2026-06-10）.

从 ``engine_server.py`` 提取为共享模块，供 ``engine_server``、``strategy_server``、
``ai_bridge`` 统一使用，消除跨模块私有 API 导入.

验证分层（从强到弱）：
1. **平台检查**：Windows TCP 限制回环地址；Linux UDS 通过 SO_PEERCRED 获取对端 UID
2. **UID 检查**：对端 UID 必须为本用户或 root
3. **进程二进制检查**：通过 /proc/<pid>/exe 验证对端可执行文件路径
4. **宽松模式**：非生产环境下可部分放行（记录 warning）
"""

from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import logging
import os
import socket
import struct
import sys

from my_trader_pkg.configs import get_config
from my_trader_pkg.ipc.constants import PRODUCTION_ENV_NAMES

logger = logging.getLogger("hx.ipc.peer_auth")

# ── 对端进程可执行文件路径白名单 ──────────────────────────────────
_ALLOWED_PEER_EXE_PATTERNS: list[str] | None = None

# ── 对端可执行文件校验和白名单(第二因子, 2026-08-09)────────────────
# 反向隔离: 仅在显式配置 ipc.allowed_peer_exe_checksums 时启用第二因子,
# 未配置则维持既有路径单因子, 不改变默认行为(避免误拒跨解释器部署)。
_ALLOWED_PEER_EXE_CHECKSUMS: set[str] | None = None


def check_peer_cred(writer: asyncio.StreamWriter) -> bool:
    """验证对端进程身份（公共入口）.

    Linux UDS：双重验证
    1. SO_PEERCRED 检查对端 UID 是否为本用户或 root
    2. /proc/<pid>/exe 验证对端可执行文件路径是否匹配期望的
       Web Monitor / Strategy Worker / AI Service 二进制

    Windows TCP：检查对端 IP 是否为 127.0.0.1.

    Returns
    -------
    bool
        True 表示通过验证.
    """
    if sys.platform == "win32":
        try:
            peername = writer.get_extra_info("peername")
            if peername and isinstance(peername, tuple) and len(peername) >= 1:
                host = peername[0]
                if host == "127.0.0.1" or host == "::1":
                    return True
                logger.warning(f"IPC 连接被拒绝：对端非回环地址 ({host})")
                return False
        except Exception:
            # V-04 修复 (2026-06-10): 异常时不再无条件放行，
            # 严格模式下拒绝连接，宽松模式才放行并记录 warning。
            if _is_strict_auth():
                logger.warning("Windows peer 身份检查异常，严格模式拒绝连接", exc_info=True)
                return False
            logger.warning("Windows peer 身份检查异常，宽松模式放行", exc_info=True)
        # peername 获取失败时的 fallback：严格模式拒绝，宽松模式放行
        if _is_strict_auth():
            logger.warning("Windows peer 身份信息不可用，严格模式拒绝连接")
            return False
        logger.warning("Windows peer 身份信息不可用，宽松模式放行")
        return True

    try:
        sock = writer.get_extra_info("socket")
        if sock is None:
            # 审计修复 (2026-08-08): 原为无条件硬拒, 与本函数其他「无法验证」
            # 分支 (getsockopt 异常 / /proc 不可读, 均走 V-04/V-08 模式感知)
            # 语义不一致 —— 宽松模式 (非生产 dev/test) 下 mock/异常传输层
            # 拿不到 socket 时应放行, 生产环境 env.name 命中强制严格仍硬拒,
            # 安全姿态不变。
            if _is_strict_auth():
                logger.warning("IPC 连接缺少 socket 信息，拒绝")
                return False
            logger.warning("IPC 连接缺少 socket 信息，宽松模式放行")
            return True

        peer_cred = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        pid, uid, _gid = struct.unpack("3i", peer_cred)
        my_uid = os.getuid()
        if uid != my_uid and uid != 0:
            logger.warning(f"IPC 连接被拒绝：对端 uid={uid} 不是本用户 ({my_uid}) 或 root")
            return False

        if not _verify_peer_process(pid):
            if _is_strict_auth():
                logger.warning(f"IPC 连接被拒绝：对端进程验证失败 pid={pid}")
                return False
            detail = _collect_peer_detail(pid, uid, writer)
            logger.warning(f"IPC 对端进程验证未通过，宽松模式放行 ({detail})")

        logger.debug(f"IPC 对端身份验证通过: pid={pid}, uid={uid}")
        return True
    except (OSError, AttributeError, struct.error) as e:
        if _is_strict_auth():
            logger.warning(f"IPC 对端身份验证失败: {e}，拒绝连接")
            return False
        detail = _collect_peer_detail(None, None, writer)
        logger.warning(f"IPC 对端身份验证不可用: {e}，宽松模式放行 ({detail})")
        return True


# ── 内部辅助 ──────────────────────────────────────────────────────


def _is_strict_auth() -> bool:
    """判断是否启用严格身份验证模式.

    规则：
    1. 生产环境（env.name 命中 PRODUCTION_ENV_NAMES 任一：prod/production/live/
       trading/real）始终强制严格模式 —— 与 HMAC 握手路径
       （engine_server._require_hmac_when_no_secret）共享唯一权威源
       ``ipc.constants.PRODUCTION_ENV_NAMES``，消除"是否生产"判定口径漂移
       （历史上此处只认字面量 "production"，导致 live/prod/real/trading 命名的
       生产机上 peer 校验这层纵深防御被 MT_IPC_STRICT_AUTH=0 静默关掉）。
    2. 默认严格模式（MT_IPC_STRICT_AUTH 未设置或设为 1/true/yes）
    3. 仅当 MT_IPC_STRICT_AUTH 显式设为 0/false/no 且非生产环境时，允许宽松模式
    """
    env_name = get_config().get_str("env.name").strip().lower()
    if env_name in PRODUCTION_ENV_NAMES:
        return True
    strict_auth = get_config().get_bool_live("ipc.strict_auth")
    return strict_auth


def _collect_peer_detail(pid: int | None, uid: int | None, writer: asyncio.StreamWriter) -> str:
    """收集对端连接的详细信息用于安全审计日志."""
    parts = []
    if pid is not None:
        parts.append(f"pid={pid}")
        try:
            exe_path = os.readlink(f"/proc/{pid}/exe")
            parts.append(f"exe={exe_path}")
        except OSError:
            logger.debug("peer_auth: 读 exe 软链失败, 留空: %r", pid, exc_info=True)
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                raw = f.read()
                cmdline = raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()
            if cmdline:
                parts.append(f"cmdline={cmdline[:200]}")
        except OSError:
            logger.debug("peer_auth: 读 cmdline 失败, 留空: %r", pid, exc_info=True)
    if uid is not None:
        parts.append(f"uid={uid}")
    try:
        peername = writer.get_extra_info("peername")
        if peername:
            parts.append(f"peer={peername}")
    except Exception:
        logger.debug("_collect_peer_detail get_extra_info(peername) 失败", exc_info=True)
    return "; ".join(parts) if parts else "unknown"


def _get_allowed_peer_exe_patterns() -> list[str]:
    """获取允许的对端可执行文件路径匹配模式.

    优先级：
    1. 环境变量 ``MT_IPC_ALLOWED_PEER_EXE``（冒号分隔的 glob 模式列表）
    2. 自动推导：当前 Python 解释器路径 + 项目根目录下常见入口
    """
    global _ALLOWED_PEER_EXE_PATTERNS
    if _ALLOWED_PEER_EXE_PATTERNS is not None:
        return _ALLOWED_PEER_EXE_PATTERNS

    explicit = get_config().get_str("ipc.allowed_peer_exe").strip()
    if explicit:
        _ALLOWED_PEER_EXE_PATTERNS = [p.strip() for p in explicit.split(":") if p.strip()]
        return _ALLOWED_PEER_EXE_PATTERNS

    patterns = []
    exe = sys.executable
    if exe:
        patterns.append(exe)
        exe_dir = os.path.dirname(exe)
        exe_name = os.path.basename(exe)
        if exe_dir and exe_name:
            patterns.append(os.path.join(exe_dir, "*" + exe_name[-8:]))
        # uv / pyenv / 部分 venv: sys.executable 是包装路径, 而 /proc/<pid>/exe
        # 解析到真实解释器。两边都进白名单, 否则严格模式下同机 IPC 自连被拒
        # (Cloud/gate-venv 复现: venv/bin/python → ~/.local/share/uv/python/.../python3.12)。
        try:
            real_exe = os.path.realpath(exe)
        except OSError:
            real_exe = ""
        if real_exe and real_exe != exe:
            patterns.append(real_exe)
            real_dir = os.path.dirname(real_exe)
            real_name = os.path.basename(real_exe)
            if real_dir and real_name:
                patterns.append(os.path.join(real_dir, "*" + real_name[-8:]))

    project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    patterns.append(os.path.join(project_dir, "*"))

    _ALLOWED_PEER_EXE_PATTERNS = patterns
    return _ALLOWED_PEER_EXE_PATTERNS


def _verify_peer_process(pid: int) -> bool:
    """通过 /proc/<pid>/exe 验证对端进程是合法进程.

    路径因子（单因子）: 读取 /proc/<pid>/exe 的符号链接目标, 与项目目录前缀 /
    允许模式列表匹配. 若无法读取 /proc（如容器受限环境）, 默认放行并记录 warning.

    第二因子（2026-08-09, HMAC 严格模式白名单双因子化）: 严格模式下, 在路径因子
    通过后再校验对端可执行文件的 sha256 是否命中期望白名单（显式配置或本地解释器
    基准）。防御「路径白名单可达但二进制内容被替换」的伪冒; 且不受解释器路径漂移
    （uv/pyenv 包装路径）影响 —— 相同的 interpreter 二进制内容一致。
    """
    try:
        exe_path = os.readlink(f"/proc/{pid}/exe")
    except OSError:
        # V-08 修复 (2026-06-10): /proc/<pid>/exe 不可读时，
        # 严格模式下拒绝连接，宽松模式才放行并记录 warning。
        if _is_strict_auth():
            logger.warning(f"无法读取 /proc/{pid}/exe（严格模式拒绝连接）")
            return False
        logger.warning(
            f"无法读取 /proc/{pid}/exe（可能容器受限或权限不足），宽松模式跳过进程二进制验证"
        )
        return True

    cmdline = ""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            raw = f.read()
            cmdline = raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()
    except OSError:
        logger.debug("peer_auth: cmdline 读取失败, 按空处理: %r", pid, exc_info=True)

    if not _match_peer_exe(exe_path, cmdline):
        patterns = _get_allowed_peer_exe_patterns()
        logger.warning(
            f"对端进程验证失败: pid={pid} exe={exe_path} cmdline={cmdline} patterns={patterns}"
        )
        return False

    # 第二因子: 严格模式下追加校验和校验。
    if _is_strict_auth():
        return _verify_peer_checksum(exe_path, pid)
    return True


def _match_peer_exe(exe_path: str, cmdline: str) -> bool:
    """路径因子: 判断对端可执行文件路径 / cmdline 是否命中白名单.

    从 ``_verify_peer_process`` 抽出, 使多出口（前缀命中 / fnmatch 命中）统一
    汇于一处, 再走第二因子（校验和）校验, 避免任一路径命中即短路、绕过严格模式
    校验和双因子。
    """
    # V-02 修复 (2026-06-10): 使用路径前缀匹配替代子串匹配，
    # 防止 /home/user/my_trader_malicious 绕过 /home/user/my_trader 的检查。
    project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    project_dir_sep = project_dir + os.sep
    if exe_path == project_dir or exe_path.startswith(project_dir_sep):
        logger.debug(f"对端进程 exe 路径以项目目录为前缀，通过: {exe_path}")
        return True

    if cmdline and (
        project_dir + " " in cmdline or cmdline.startswith((project_dir_sep, project_dir + " "))
    ):
        logger.debug(f"对端进程 cmdline 包含项目目录路径前缀，通过: {cmdline}")
        return True

    patterns = _get_allowed_peer_exe_patterns()
    for pattern in patterns:
        if fnmatch.fnmatch(exe_path, pattern):
            logger.debug(f"对端进程 exe 匹配模式 {pattern!r}，通过: {exe_path}")
            return True
        if cmdline and fnmatch.fnmatch(cmdline, pattern):
            logger.debug(f"对端进程 cmdline 匹配模式 {pattern!r}，通过: {cmdline}")
            return True
    return False


def _sha256_file(path: str) -> str:
    """计算文件内容的 sha256 十六进制摘要."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def _get_expected_peer_checksums() -> set[str] | None:
    """获取期望的对端可执行文件 sha256 集合（缓存）.

    反向隔离: 仅在显式配置 ``ipc.allowed_peer_exe_checksums``（env
    ``MT_IPC_ALLOWED_PEER_EXE_CHECKSUMS``, 冒号分隔）时返回集合 —— 只信任明确
    列出的校验和; 未配置时返回 None, 调用方退化为仅路径单因子（默认行为不变,
    不误拒跨解释器部署）。结果缓存, 避免每次握手重复解析。
    """
    global _ALLOWED_PEER_EXE_CHECKSUMS
    if _ALLOWED_PEER_EXE_CHECKSUMS is not None:
        return _ALLOWED_PEER_EXE_CHECKSUMS

    explicit = get_config().get_str("ipc.allowed_peer_exe_checksums").strip()
    if not explicit:
        return None
    _ALLOWED_PEER_EXE_CHECKSUMS = {s.strip().lower() for s in explicit.split(":") if s.strip()}
    return _ALLOWED_PEER_EXE_CHECKSUMS


def _verify_peer_checksum(exe_path: str, pid: int) -> bool:
    """第二因子: 校验对端可执行文件 sha256 是否命中期望集合.

    路径因子已通过, 此处的校验和失败即拒绝（strict 模式）; 若对端文件不可读
    （路径因子已过, 通常为容器受限）, 退化为仅路径单因子（记录 warning, 不误拒）。
    """
    expected = _get_expected_peer_checksums()
    if expected is None:
        # 无基准 → 退化为路径单因子, 不误拒
        logger.warning("对端校验和无基准, 严格模式退化为路径单因子: pid=%d", pid)
        return True
    try:
        digest = _sha256_file(exe_path)
    except OSError:
        logger.warning(
            "无法读取对端可执行文件做校验和（路径因子已通过, 退化为单因子）: pid=%d exe=%s",
            pid,
            exe_path,
        )
        return True
    if digest in expected:
        logger.debug("对端进程校验和命中白名单: pid=%d digest=%s", pid, digest)
        return True
    logger.warning(
        "对端进程校验和不匹配（严格模式拒绝）: pid=%d exe=%s digest=%s",
        pid,
        exe_path,
        digest,
    )
    return False
